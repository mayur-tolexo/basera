use super::*;
use basera_core::{FsAccess::*, FsRule, NetRule, PolicyLayer};

fn rule(path: &str, access: &[basera_core::FsAccess]) -> FsRule {
    FsRule {
        path: path.into(),
        access: access.to_vec(),
    }
}

fn layers(
    platform: Vec<FsRule>,
    tenant: Option<Vec<FsRule>>,
    agent: Option<Vec<FsRule>>,
) -> Layers {
    validate(&PolicyLayers {
        platform: PolicyLayer {
            fs: Some(platform),
            net: None,
        },
        tenant: PolicyLayer {
            fs: tenant,
            net: None,
        },
        agent: PolicyLayer {
            fs: agent,
            net: None,
        },
    })
    .unwrap()
}

#[test]
fn paths_must_be_normal_and_absolute() {
    for (p, ok) in [
        ("/workspace", true),
        ("/usr/lib", true),
        ("/", true),
        ("workspace", false),
        ("/a/../etc", false),
        ("/a/./b", false),
        ("//etc", false),
        ("/a//b", false),
    ] {
        assert_eq!(is_normal_absolute(Path::new(p)), ok, "{p}");
    }
    let bad = PolicyLayers {
        agent: PolicyLayer {
            fs: Some(vec![rule("/w/../etc", &[Read])]),
            net: None,
        },
        ..Default::default()
    };
    assert!(matches!(
        validate(&bad),
        Err(PolicyError::BadPath { layer: "agent", .. })
    ));
    let empty = PolicyLayers {
        tenant: PolicyLayer {
            fs: Some(vec![rule("/w", &[])]),
            net: None,
        },
        ..Default::default()
    };
    assert!(matches!(
        validate(&empty),
        Err(PolicyError::NoAccess { .. })
    ));
}

#[test]
fn beneath_compares_components() {
    assert!(is_beneath(Path::new("/usr/lib"), Path::new("/usr")));
    assert!(is_beneath(Path::new("/usr"), Path::new("/usr")));
    assert!(!is_beneath(Path::new("/usrx"), Path::new("/usr")));
}

#[test]
fn agent_layer_cannot_widen_tenant_layer() {
    let l = layers(
        vec![
            rule("/workspace", &[Read, Write]),
            rule("/usr", &[Read, Execute]),
        ],
        Some(vec![rule("/workspace", &[Read])]),
        Some(vec![
            rule("/workspace", &[Read, Write]),
            rule("/etc", &[Read]),
        ]),
    );
    let eff = effective(&l);
    assert_eq!(
        allowed(&eff.fs, Path::new("/workspace/x")),
        Access::READ,
        "write was removed by the tenant"
    );
    assert!(
        allowed(&eff.fs, Path::new("/etc/passwd")).is_empty(),
        "the platform never granted /etc"
    );
    assert!(
        allowed(&eff.fs, Path::new("/usr/bin/sh")).is_empty(),
        "the tenant never granted /usr"
    );
    assert_eq!(
        denied_by(&l, Path::new("/workspace/x"), Access::WRITE),
        Some("tenant")
    );
    assert_eq!(
        denied_by(&l, Path::new("/etc/passwd"), Access::READ),
        Some("platform")
    );
}

#[test]
fn deeper_grant_narrows() {
    let l = layers(
        vec![rule("/workspace", &[Read, Write])],
        Some(vec![rule("/workspace/out", &[Read, Write])]),
        None,
    );
    let eff = effective(&l);
    assert!(allowed(&eff.fs, Path::new("/workspace/in")).is_empty());
    assert_eq!(
        allowed(&eff.fs, Path::new("/workspace/out/a")),
        Access::READ | Access::WRITE
    );
}

#[test]
fn omitted_layers_do_not_restrict_but_empty_ones_deny() {
    let l = layers(vec![rule("/workspace", &[Read])], None, None);
    assert_eq!(
        allowed(&effective(&l).fs, Path::new("/workspace/a")),
        Access::READ
    );
    let l = layers(vec![rule("/workspace", &[Read])], Some(vec![]), None);
    assert!(allowed(&effective(&l).fs, Path::new("/workspace/a")).is_empty());
}

#[test]
fn ports_and_hosts_intersect() {
    let tcp = |port, host: Option<&str>| NetRule {
        proto: NetProto::Tcp,
        port: Some(port),
        host: host.map(Into::into),
        preset: None,
    };
    let l = validate(&PolicyLayers {
        platform: PolicyLayer {
            fs: None,
            net: Some(vec![tcp(443, None), tcp(80, None)]),
        },
        tenant: PolicyLayer {
            fs: None,
            net: Some(vec![
                tcp(443, Some("api.github.com")),
                tcp(443, Some("pypi.org")),
            ]),
        },
        agent: PolicyLayer {
            fs: None,
            net: Some(vec![tcp(443, Some("api.github.com")), tcp(22, None)]),
        },
    })
    .unwrap();
    let eff = effective(&l);
    assert_eq!(
        eff.net,
        Some(vec![PortGrant {
            proto: NetProto::Tcp,
            port: 443,
            host: Some("api.github.com".into())
        }]),
        "port 80 and 22 are not granted by every layer, and pypi.org is not asked for by the agent"
    );
}

#[test]
fn a_host_without_a_port_is_every_port_of_that_host() {
    let rule = |port: Option<u16>, host: Option<&str>| NetRule {
        proto: NetProto::Tcp,
        port,
        host: host.map(Into::into),
        preset: None,
    };
    let agent = |net| PolicyLayers {
        platform: PolicyLayer {
            fs: None,
            net: Some(vec![rule(Some(443), None), rule(Some(8080), None)]),
        },
        tenant: PolicyLayer::default(),
        agent: PolicyLayer {
            fs: None,
            net: Some(net),
        },
    };
    let eff = effective(&validate(&agent(vec![rule(None, Some("example.com"))])).unwrap());
    let net = eff.net;
    assert!(egress_allowed(&net, "example.com", 443));
    assert!(egress_allowed(&net, "example.com", 8080));
    assert!(
        !egress_allowed(&net, "example.com", 22),
        "the platform grants no 22"
    );
    assert!(!egress_allowed(&net, "other.com", 443));

    // Alone, it reaches every port of the host and nothing else.
    let only = validate(&PolicyLayers {
        platform: PolicyLayer::default(),
        tenant: PolicyLayer::default(),
        agent: PolicyLayer {
            fs: None,
            net: Some(vec![rule(None, Some("example.com"))]),
        },
    })
    .unwrap();
    let net = effective(&only).net;
    assert!(egress_allowed(&net, "example.com", 22));
    assert!(!egress_allowed(&net, "other.com", 22));

    for bad in [
        rule(None, None),
        rule(Some(0), None),
        rule(Some(0), Some("example.com")),
    ] {
        assert!(
            matches!(
                validate(&agent(vec![bad.clone()])),
                Err(PolicyError::NoPort { .. })
            ),
            "{bad:?} names no port and no host"
        );
    }
}

/// Property: for many generated layer sets, every effective grant is allowed by each layer.
#[test]
fn effective_is_never_wider_than_any_layer() {
    let paths = [
        "/",
        "/workspace",
        "/workspace/a",
        "/workspace/a/b",
        "/usr",
        "/usr/lib",
        "/etc",
        "/tmp",
    ];
    let accesses = [
        Access::READ,
        Access::WRITE,
        Access::EXECUTE,
        Access::READ | Access::WRITE,
        Access::READ | Access::EXECUTE,
    ];
    let mut seed: u64 = 0x9e3779b97f4a7c15;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let gen_layer = |next: &mut dyn FnMut() -> u64| -> Option<Vec<Grant>> {
        if next().is_multiple_of(5) {
            return None;
        }
        Some(
            (0..next() % 4)
                .map(|_| Grant {
                    path: paths[(next() % 8) as usize].into(),
                    access: accesses[(next() % 5) as usize],
                })
                .collect(),
        )
    };
    for _ in 0..2000 {
        let l = Layers {
            platform: Layer {
                fs: gen_layer(&mut next),
                ..Default::default()
            },
            tenant: Layer {
                fs: gen_layer(&mut next),
                ..Default::default()
            },
            agent: Layer {
                fs: gen_layer(&mut next),
                ..Default::default()
            },
        };
        let eff = effective(&l);
        for probe in paths
            .iter()
            .chain(["/workspace/a/b/c", "/usr/lib/x"].iter())
        {
            let got = allowed(&eff.fs, Path::new(probe));
            for (name, layer) in l.iter() {
                let cap = allowed(&layer.fs, Path::new(probe));
                assert!(
                    cap.contains(got),
                    "{name} grants {cap:?} on {probe} but effective grants {got:?}: {l:?}"
                );
            }
        }
    }
}

#[test]
fn wire_round_trip() {
    let req = wire::Request {
        version: wire::VERSION,
        mode: wire::Mode::Init(wire::InitSpec {
            workspace: "/var/lib/basera/ws".into(),
            ro_binds: vec!["/usr".into()],
            cgroup: None,
            hostname: "demo".into(),
            layers: layers(vec![rule("/workspace", &[Read])], None, None),
            min_landlock_abi: 1,
            egress_socket: None,
            ports_socket: Some("/var/lib/basera/ports/a.sock".into()),
            hidden: vec!["/etc/basera".into()],
        }),
    };
    let back: wire::Request = serde_json::from_str(&serde_json::to_string(&req).unwrap()).unwrap();
    assert_eq!(back, req);
    let spawn = wire::ToInit::Spawn {
        id: 7,
        argv: vec!["true".into()],
        env: vec![("PATH".into(), "/usr/bin".into())],
        cwd: "/workspace".into(),
        stdin: false,
        tty: None,
        streams: None,
        confirm: false,
        root: None,
        window: None,
    };
    let text = serde_json::to_string(&spawn).unwrap();
    assert!(text.contains("\"op\":\"spawn\""), "{text}");
    assert_eq!(serde_json::from_str::<wire::ToInit>(&text).unwrap(), spawn);
    // A request from before terminals parses without one.
    let old = r#"{"op":"spawn","id":1,"argv":["sh"],"env":[],"cwd":"/workspace"}"#;
    assert!(matches!(
        serde_json::from_str::<wire::ToInit>(old).unwrap(),
        wire::ToInit::Spawn { tty: None, .. }
    ));
    let pty = wire::ToInit::Spawn {
        id: 8,
        argv: vec!["sh".into()],
        env: vec![],
        cwd: "/workspace".into(),
        stdin: false,
        tty: Some(wire::TtySize { cols: 80, rows: 24 }),
        streams: None,
        confirm: false,
        root: None,
        window: None,
    };
    let text = serde_json::to_string(&pty).unwrap();
    assert_eq!(serde_json::from_str::<wire::ToInit>(&text).unwrap(), pty);
    let resize = wire::ToInit::Resize {
        id: 8,
        cols: 120,
        rows: 40,
    };
    let text = serde_json::to_string(&resize).unwrap();
    assert!(text.contains("\"op\":\"resize\""), "{text}");
    assert_eq!(serde_json::from_str::<wire::ToInit>(&text).unwrap(), resize);
    let ev: wire::FromInit =
        serde_json::from_str(r#"{"event":"exited","id":7,"code":137}"#).unwrap();
    assert_eq!(
        ev,
        wire::FromInit::Exited {
            id: 7,
            code: 137,
            signal: None
        },
        "an exit from a pid 1 that predates signals"
    );
    let piped = wire::ToInit::Spawn {
        id: 9,
        argv: vec!["cat".into()],
        env: vec![],
        cwd: "/workspace".into(),
        stdin: false,
        tty: None,
        streams: Some([1, 2, 3].map(|id| wire::Dial {
            id,
            nonce: format!("n{id}"),
        })),
        confirm: true,
        root: None,
        window: None,
    };
    let text = serde_json::to_string(&piped).unwrap();
    assert_eq!(serde_json::from_str::<wire::ToInit>(&text).unwrap(), piped);
    assert!(!text.contains("\"root\""), "left out unless set: {text}");
    let chrooted = wire::ToInit::Spawn {
        id: 10,
        argv: vec!["/basera-display".into()],
        env: vec![],
        cwd: "/".into(),
        stdin: true,
        tty: None,
        streams: None,
        confirm: false,
        root: Some("/opt/basera/display".into()),
        window: None,
    };
    let text = serde_json::to_string(&chrooted).unwrap();
    assert_eq!(
        serde_json::from_str::<wire::ToInit>(&text).unwrap(),
        chrooted
    );
    let windowed = wire::ToInit::Spawn {
        id: 11,
        argv: vec!["yes".into()],
        env: vec![],
        cwd: "/".into(),
        stdin: false,
        tty: None,
        streams: None,
        confirm: false,
        root: None,
        window: Some(1 << 20),
    };
    let text = serde_json::to_string(&windowed).unwrap();
    assert_eq!(
        serde_json::from_str::<wire::ToInit>(&text).unwrap(),
        windowed
    );
    assert!(
        !serde_json::to_string(&piped).unwrap().contains("window"),
        "left out unless set"
    );
    let consumed = wire::ToInit::Consumed {
        id: 11,
        bytes: 65536,
    };
    let text = serde_json::to_string(&consumed).unwrap();
    assert!(text.contains("\"op\":\"consumed\""), "{text}");
    assert_eq!(
        serde_json::from_str::<wire::ToInit>(&text).unwrap(),
        consumed
    );
    // A pid 1 reads fields a newer daemon adds as absent rather than refusing the message.
    let newer = text.replace("\"root\"", "\"from_the_future\":1,\"root\"");
    assert!(
        serde_json::from_str::<wire::ToInit>(&newer).is_ok(),
        "{newer}"
    );
    let killed = wire::FromInit::Exited {
        id: 9,
        code: 137,
        signal: Some(9),
    };
    let text = serde_json::to_string(&killed).unwrap();
    assert_eq!(
        serde_json::from_str::<wire::FromInit>(&text).unwrap(),
        killed
    );
}

#[test]
fn control_tokens_round_trip() {
    let token = wire::ToInit::Token {
        token: "ab12".into(),
    };
    let text = serde_json::to_string(&token).unwrap();
    assert_eq!(text, r#"{"op":"token","token":"ab12"}"#);
    assert_eq!(serde_json::from_str::<wire::ToInit>(&text).unwrap(), token);
    let hello = wire::Reconnect::Hello {
        token: "ab12".into(),
    };
    let text = serde_json::to_string(&hello).unwrap();
    assert_eq!(text, r#"{"event":"hello","token":"ab12"}"#);
    assert_eq!(
        serde_json::from_str::<wire::Reconnect>(&text).unwrap(),
        hello
    );
    // Every daemon reads command events as FromInit and skips a frame that isn't one.
    assert!(serde_json::from_str::<wire::FromInit>(&text).is_err());
    assert!(
        serde_json::from_str::<wire::Reconnect>(r#"{"event":"started","id":1,"pid":2}"#).is_err()
    );
}

#[test]
fn file_changes_and_their_answers_round_trip() {
    for change in [
        wire::FileChange::Write {
            path: "a/b.txt".into(),
            offset: 4,
            create: true,
            truncate: false,
            sync: true,
        },
        wire::FileChange::SetLen {
            path: "a/b.txt".into(),
            len: 9,
        },
        wire::FileChange::Remove {
            path: "a".into(),
            recursive: true,
        },
        wire::FileChange::Rename {
            from: "a".into(),
            to: "c/d".into(),
        },
    ] {
        let req = wire::ToInit::File {
            id: 3,
            nonce: "ab".into(),
            change,
        };
        let text = serde_json::to_string(&req).unwrap();
        assert!(text.contains("\"op\":\"file\""), "{text}");
        assert_eq!(serde_json::from_str::<wire::ToInit>(&text).unwrap(), req);
    }
    let text = serde_json::to_string(&wire::ToInit::File {
        id: 3,
        nonce: "ab".into(),
        change: wire::FileChange::Remove {
            path: "x".into(),
            recursive: false,
        },
    })
    .unwrap();
    assert!(text.contains("\"kind\":\"remove\""), "{text}");
    // A success is short; the fields a change doesn't set read as zero.
    let ok: wire::FileReply = serde_json::from_str(r#"{"existed":true}"#).unwrap();
    assert_eq!((ok.error, ok.size, ok.existed), (None, 0, true));
    let failed = wire::FileReply {
        error: Some(wire::FileFailure {
            errno: 18,
            message: "outside".into(),
            outside: true,
        }),
        ..Default::default()
    };
    let text = serde_json::to_string(&failed).unwrap();
    assert_eq!(
        serde_json::from_str::<wire::FileReply>(&text).unwrap(),
        failed
    );
}

#[test]
fn hosts_and_wildcards() {
    for (p, h, ok) in [
        ("pypi.org", "pypi.org", true),
        ("pypi.org", "PyPI.org.", true),
        ("pypi.org", "files.pypi.org", false),
        ("*.github.com", "api.github.com", true),
        ("*.github.com", "a.b.github.com", true),
        ("*.github.com", "github.com", false),
        ("*.github.com", "evilgithub.com", false),
    ] {
        assert_eq!(host_matches(p, h), ok, "{p} vs {h}");
    }
    let g = |port, host: Option<&str>| PortGrant {
        proto: NetProto::Tcp,
        port,
        host: host.map(Into::into),
    };
    let net = Some(vec![
        g(443, Some("pypi.org")),
        g(443, Some("*.pythonhosted.org")),
        g(80, None),
    ]);
    assert!(egress_allowed(&net, "pypi.org", 443));
    assert!(egress_allowed(&net, "files.pythonhosted.org", 443));
    assert!(!egress_allowed(&net, "pypi.org", 22));
    assert!(!egress_allowed(&net, "example.com", 443));
    assert!(egress_allowed(&net, "example.com", 80), "port-only rule");
    assert!(
        !egress_allowed(&None, "pypi.org", 443),
        "no grants, no egress"
    );
}

#[test]
fn wildcard_hosts_narrow_across_layers() {
    let g = |host: &str| PortGrant {
        proto: NetProto::Tcp,
        port: 443,
        host: Some(host.into()),
    };
    let tenant = vec![g("*.pythonhosted.org"), g("pypi.org"), g("*.github.com")];
    let agent = vec![
        g("files.pythonhosted.org"),
        g("pypi.org"),
        g("*.api.github.com"),
    ];
    let mut got: Vec<_> = intersect_ports(&tenant, &agent)
        .into_iter()
        .filter_map(|p| p.host)
        .collect();
    got.sort();
    assert_eq!(
        got,
        ["*.api.github.com", "files.pythonhosted.org", "pypi.org"]
    );
    assert!(
        intersect_ports(&[g("*.github.com")], &[g("github.com")]).is_empty(),
        "a wildcard does not cover its apex"
    );
    assert!(intersect_ports(&[g("pypi.org")], &[g("*.pypi.org")]).is_empty());
}

#[test]
fn frames_round_trip() {
    let mut buf = vec![];
    let a = wire::FromInit::Output {
        id: 3,
        fd: 1,
        data: "aGk=".into(),
    };
    let b = wire::FromInit::Exited {
        id: 3,
        code: 0,
        signal: None,
    };
    wire::write_frame(&mut buf, &a).unwrap();
    wire::write_frame(&mut buf, &b).unwrap();
    let mut r = std::io::Cursor::new(buf);
    assert_eq!(wire::read_frame::<wire::FromInit>(&mut r).unwrap(), a);
    assert_eq!(wire::read_frame::<wire::FromInit>(&mut r).unwrap(), b);
    assert!(wire::read_frame::<wire::FromInit>(&mut r).is_err(), "EOF");
}

#[test]
fn connect_and_its_hello_round_trip() {
    let c = wire::ToInit::Connect {
        id: 9,
        port: 8000,
        nonce: "ab".into(),
    };
    let text = serde_json::to_string(&c).unwrap();
    assert!(text.contains("\"op\":\"connect\""), "{text}");
    assert_eq!(serde_json::from_str::<wire::ToInit>(&text).unwrap(), c);
    // A request and a hello from before nonces parse with none.
    let old: wire::ToInit = serde_json::from_str(r#"{"op":"connect","id":9,"port":80}"#).unwrap();
    assert!(matches!(old, wire::ToInit::Connect { nonce, .. } if nonce.is_empty()));
    let ok: wire::IngressHello = serde_json::from_str(r#"{"id":9}"#).unwrap();
    assert_eq!(
        ok,
        wire::IngressHello {
            id: 9,
            nonce: String::new(),
            error: None
        }
    );
    let refused = wire::IngressHello {
        id: 9,
        nonce: "ab".into(),
        error: Some("connection refused".into()),
    };
    let back: wire::IngressHello =
        serde_json::from_str(&serde_json::to_string(&refused).unwrap()).unwrap();
    assert_eq!(back, refused);
    // A spec from before ports still parses.
    let old: wire::SandboxInit =
        serde_json::from_str(r#"{"control":"/run/basera/control.sock","egress":true}"#).unwrap();
    assert_eq!(old.ports, None);
}

#[test]
fn presets_stand_for_a_package_registrys_hosts() {
    let rules: Vec<NetRule> =
        serde_json::from_value(serde_json::json!([{"preset": "pypi"}, {"preset": "npm"}])).unwrap();
    let l = validate(&PolicyLayers {
        platform: PolicyLayer::default(),
        tenant: PolicyLayer::default(),
        agent: PolicyLayer {
            fs: None,
            net: Some(rules),
        },
    })
    .unwrap();
    let net = effective(&l).net;
    assert!(egress_allowed(&net, "pypi.org", 443));
    assert!(egress_allowed(&net, "files.pythonhosted.org", 443));
    assert!(egress_allowed(&net, "registry.npmjs.org", 443));
    assert!(!egress_allowed(&net, "example.com", 443));
    // A tenant that allows only pypi keeps an agent's npm preset out.
    let pypi: Vec<NetRule> =
        serde_json::from_value(serde_json::json!([{"preset": "pypi"}])).unwrap();
    let both: Vec<NetRule> =
        serde_json::from_value(serde_json::json!([{"preset": "pypi"}, {"preset": "npm"}])).unwrap();
    let l = validate(&PolicyLayers {
        platform: PolicyLayer::default(),
        tenant: PolicyLayer {
            fs: None,
            net: Some(pypi),
        },
        agent: PolicyLayer {
            fs: None,
            net: Some(both),
        },
    })
    .unwrap();
    let net = effective(&l).net;
    assert!(egress_allowed(&net, "pypi.org", 443));
    assert!(!egress_allowed(&net, "registry.npmjs.org", 443));
    // Unknown presets, and presets with their own port or host, are refused.
    for bad in [
        serde_json::json!([{"preset": "nope"}]),
        serde_json::json!([{"preset": "pypi", "port": 22}]),
    ] {
        let rules: Vec<NetRule> = serde_json::from_value(bad).unwrap();
        assert!(
            validate(&PolicyLayers {
                platform: PolicyLayer::default(),
                tenant: PolicyLayer::default(),
                agent: PolicyLayer {
                    fs: None,
                    net: Some(rules)
                },
            })
            .is_err()
        );
    }
}

#[test]
fn the_internet_preset_and_presets_of_your_own() {
    let rules = |v: serde_json::Value| -> Vec<NetRule> { serde_json::from_value(v).unwrap() };
    let agent = |net| PolicyLayers {
        platform: PolicyLayer::default(),
        tenant: PolicyLayer::default(),
        agent: PolicyLayer {
            fs: None,
            net: Some(net),
        },
    };
    let l = validate(&agent(rules(serde_json::json!([{"preset": "internet"}])))).unwrap();
    let net = effective(&l).net;
    assert!(egress_allowed(&net, "example.com", 443));
    assert!(egress_allowed(&net, "example.org", 80));
    assert!(!egress_allowed(&net, "example.com", 22), "web ports only");

    let mut mine = Presets::new();
    mine.insert(
        "artifacts".into(),
        vec![
            parse_preset_entry("artifactory.example.com:443").unwrap(),
            parse_preset_entry("*.jfrog.io:443").unwrap(),
        ],
    );
    let l = validate_with(
        &agent(rules(serde_json::json!([{"preset": "artifacts"}]))),
        &mine,
    )
    .unwrap();
    let net = effective(&l).net;
    assert!(egress_allowed(&net, "artifactory.example.com", 443));
    assert!(egress_allowed(&net, "acme.jfrog.io", 443));
    assert!(!egress_allowed(&net, "pypi.org", 443));
    assert!(
        validate(&agent(rules(serde_json::json!([{"preset": "artifacts"}])))).is_err(),
        "not defined here"
    );
    assert_eq!(
        parse_preset_entry("*:443").unwrap(),
        (None, 443),
        "* is any host"
    );
    for bad in ["nohost", "h:notaport", "h:0", ":443"] {
        assert!(parse_preset_entry(bad).is_err(), "{bad}");
    }
}

#[test]
fn a_star_host_is_every_host() {
    let rule = |port: Option<u16>, host: Option<&str>| NetRule {
        proto: NetProto::Tcp,
        port,
        host: host.map(Into::into),
        preset: None,
    };
    let only = |net| PolicyLayers {
        platform: PolicyLayer::default(),
        tenant: PolicyLayer::default(),
        agent: PolicyLayer {
            fs: None,
            net: Some(net),
        },
    };
    // Without a port: every host on every port.
    let all = effective(&validate(&only(vec![rule(None, Some("*"))])).unwrap()).net;
    assert!(egress_allowed(&all, "example.com", 443));
    assert!(egress_allowed(&all, "db.example.org", 5432));
    // With one: every host on that port only.
    let web = effective(&validate(&only(vec![rule(Some(443), Some("*"))])).unwrap()).net;
    assert!(egress_allowed(&web, "example.com", 443));
    assert!(!egress_allowed(&web, "example.com", 22));
    // A layer above still narrows it.
    let mut narrowed = only(vec![rule(None, Some("*"))]);
    narrowed.tenant = PolicyLayer {
        fs: None,
        net: Some(vec![rule(Some(443), None)]),
    };
    let net = effective(&validate(&narrowed).unwrap()).net;
    assert!(egress_allowed(&net, "example.com", 443));
    assert!(
        !egress_allowed(&net, "example.com", 22),
        "the tenant grants only 443"
    );
    // An empty rule still names nothing.
    assert!(matches!(
        validate(&only(vec![rule(None, None)])),
        Err(PolicyError::NoPort { .. })
    ));
}

#[test]
fn udp_grants_reach_only_udp_and_names_follow_any_grant() {
    let grant = |proto, port: u16, host: Option<&str>| PortGrant {
        proto,
        port,
        host: host.map(Into::into),
    };
    let net = Some(vec![
        grant(NetProto::Udp, 53, Some("dns.example.com")),
        grant(NetProto::Tcp, 5432, Some("*.db.example.com")),
    ]);
    assert!(egress_allowed_over(
        &net,
        NetProto::Udp,
        "dns.example.com",
        53
    ));
    assert!(
        !egress_allowed_over(&net, NetProto::Tcp, "dns.example.com", 53),
        "a UDP grant is no TCP one"
    );
    assert!(!egress_allowed(&net, "dns.example.com", 53));
    assert!(egress_allowed(&net, "pg.db.example.com", 5432));
    assert!(name_granted(&net, "dns.example.com"));
    assert!(name_granted(&net, "pg.db.example.com"));
    assert!(!name_granted(&net, "other.example.com"));
    assert!(
        !name_granted(&None, "dns.example.com"),
        "no policy, no names"
    );
    let any = Some(vec![grant(NetProto::Tcp, 443, None)]);
    assert!(
        name_granted(&any, "anything.example.org"),
        "a host-less grant reaches every name"
    );
}

#[test]
fn network_hosts_match_addresses_inside_them() {
    for (p, h, ok) in [
        ("203.0.113.0/24", "203.0.113.0", true),
        ("203.0.113.0/24", "203.0.113.255", true),
        ("203.0.113.0/24", "203.0.112.255", false),
        ("203.0.113.0/24", "203.0.114.0", false),
        ("203.0.113.0/24", "::ffff:203.0.113.9", true),
        ("203.0.113.0/24", "203.0.113.128/25", true),
        ("203.0.113.0/24", "203.0.112.0/23", false),
        ("203.0.113.7/32", "203.0.113.7", true),
        ("203.0.113.7/32", "203.0.113.8", false),
        ("0.0.0.0/0", "198.51.100.1", true),
        ("0.0.0.0/0", "2001:db8::1", false),
        ("203.0.113.7", "203.0.113.7", true),
        ("203.0.113.7", "::ffff:203.0.113.7", true),
        ("2001:db8::/32", "2001:db8:ffff::1", true),
        ("2001:db8::/32", "2001:db9::1", false),
        ("2001:DB8::/32", "2001:0db8::1", true),
        ("2001:db8::1", "2001:0db8:0000::0001", true),
        ("2001:db8::/128", "2001:db8::1", false),
        ("::/0", "2001:db8::1", true),
        ("203.0.113.0/24", "203.0.113.5.example.com", false),
        ("203.0.113.0/24", "example.com", false),
        ("203.0.113.0/33", "203.0.113.5", false),
        // Name rules are unchanged, for names and addresses alike.
        ("example.com", "example.com", true),
        ("example.com", "203.0.113.5", false),
        ("*.example.com", "a.example.com", true),
    ] {
        assert_eq!(host_matches(p, h), ok, "{p} vs {h}");
    }
}

#[test]
fn a_network_grant_reaches_addresses_but_answers_no_names() {
    let grant = |port, host: &str| PortGrant {
        proto: NetProto::Tcp,
        port,
        host: Some(host.into()),
    };
    let net = Some(vec![
        grant(443, "203.0.113.0/24"),
        grant(ANY_PORT, "2001:db8::/32"),
    ]);
    assert!(egress_allowed(&net, "203.0.113.10", 443));
    assert!(!egress_allowed(&net, "203.0.113.10", 22), "that port only");
    assert!(!egress_allowed(&net, "198.51.100.10", 443));
    assert!(egress_allowed(&net, "2001:db8::5", 5432));
    assert!(name_granted(&net, "203.0.113.10"));
    assert!(
        !name_granted(&net, "example.com"),
        "a network grant doesn't make the resolver answer names"
    );
}

#[test]
fn layers_meet_at_the_narrower_network() {
    let rule = |host: &str| NetRule {
        proto: NetProto::Tcp,
        port: Some(443),
        host: Some(host.into()),
        preset: None,
    };
    let l = validate(&PolicyLayers {
        platform: PolicyLayer {
            fs: None,
            net: Some(vec![rule("10.0.0.0/8")]),
        },
        tenant: PolicyLayer::default(),
        agent: PolicyLayer {
            fs: None,
            net: Some(vec![rule("10.1.0.0/16"), rule("192.168.0.0/16")]),
        },
    })
    .unwrap();
    let net = effective(&l).net;
    assert_eq!(
        net.as_ref()
            .unwrap()
            .iter()
            .map(|g| g.host.as_deref())
            .collect::<Vec<_>>(),
        [Some("10.1.0.0/16")]
    );
    assert!(egress_allowed(&net, "10.1.2.3", 443));
    assert!(!egress_allowed(&net, "10.2.0.1", 443));
}

#[test]
fn malformed_networks_are_refused_when_written_and_match_nothing_when_stored() {
    for bad in [
        "1.2.3.0/33",
        "2001:db8::/129",
        "1.2.3.0/",
        "1.2.3.0/+8",
        "example.com/24",
        "1.2.3/24",
        "010.0.0.1",
        "1.2.3",
        "[2001:db8::1]",
        "2001:db8::1%eth0",
        "2001:db8::zz",
    ] {
        assert!(check_host(bad).is_err(), "{bad}");
        assert!(!host_matches(bad, "1.2.3.4"), "{bad}");
        let net = Some(vec![PortGrant {
            proto: NetProto::Tcp,
            port: ANY_PORT,
            host: Some(bad.into()),
        }]);
        assert!(!egress_allowed(&net, "1.2.3.4", 443), "{bad}");
    }
    for good in [
        "1.2.3.0/24",
        "10.0.0.5/8",
        "3com.example",
        "2001:db8::/32",
        "1.2.3.4",
        "example.com",
        "*.example.com",
    ] {
        assert!(check_host(good).is_ok(), "{good}");
    }
    assert_eq!(
        parse_preset_entry("2001:db8::/32:443").unwrap(),
        (Some("2001:db8::/32".into()), 443)
    );
}

#[test]
fn a_network_with_host_bits_is_its_whole_network() {
    for (h, ok) in [
        ("10.200.1.1", true),
        ("10.0.0.5", true),
        ("11.0.0.1", false),
    ] {
        assert_eq!(host_matches("10.0.0.5/8", h), ok, "{h}");
    }
}

#[test]
fn a_name_and_a_network_meet_at_nothing() {
    let rule = |host: &str| NetRule {
        proto: NetProto::Tcp,
        port: Some(443),
        host: Some(host.into()),
        preset: None,
    };
    let l = validate(&PolicyLayers {
        platform: PolicyLayer::default(),
        tenant: PolicyLayer {
            fs: None,
            net: Some(vec![rule("*.example.com")]),
        },
        agent: PolicyLayer {
            fs: None,
            net: Some(vec![rule("203.0.113.0/24")]),
        },
    })
    .unwrap();
    assert_eq!(effective(&l).net, Some(vec![]));
}

#[test]
fn routes_name_hosts_and_an_upstream() {
    let ok = serde_json::json!([{"hosts": ["api.example.com", "*.example.org", "*"], "via": "gw"}]);
    assert!(bad_routes(&ok).is_empty(), "{:?}", bad_routes(&ok));
    assert!(bad_routes(&serde_json::Value::Null).is_empty());
    for (bad, why) in [
        (serde_json::json!([{"hosts": ["a.test"], "via": ""}]), "via"),
        (
            serde_json::json!([{"hosts": [], "via": "gw"}]),
            "at least one",
        ),
        (
            serde_json::json!([{"hosts": ["10.0.0.1"], "via": "gw"}]),
            "not an address",
        ),
        (
            serde_json::json!([{"hosts": ["10.0.0.0/8"], "via": "gw"}]),
            "not an address",
        ),
        (
            serde_json::json!([{"hosts": ["1.2.3.999"], "via": "gw"}]),
            "not an address",
        ),
        (
            serde_json::json!([{"hosts": [""], "via": "gw"}]),
            "non-empty",
        ),
        (
            serde_json::json!([{"hosts": [7], "via": "gw"}]),
            "non-empty",
        ),
    ] {
        let e = bad_routes(&bad);
        assert!(e.iter().any(|m| m.contains(why)), "{bad}: {e:?}");
    }
}

#[test]
fn a_star_route_covers_every_name() {
    assert!(route_matches("*", "anything.test"));
    assert!(route_matches("*.example.com", "a.example.com"));
    assert!(!route_matches("*.example.com", "example.com"));
    assert!(route_matches("API.example.com.", "api.example.com"));
}
