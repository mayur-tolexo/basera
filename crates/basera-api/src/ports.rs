//! Exposed ports: the rules for `spec.ports`, shared by daemons and routers so both name and
//! refuse the same things.

use crate::kinds::PortSpec;

/// Ports per agent, so one agent can't crowd the slug namespace.
pub const MAX_PORTS: usize = 32;

/// The in-sandbox egress proxy: reaching it from outside would hand callers the agent's way out.
pub const RESERVED_PORTS: &[u16] = &[3128];

/// A DNS label: lowercase letters, digits and inner hyphens, at most 63 characters.
pub fn valid_slug(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && !s.starts_with('-')
        && !s.ends_with('-')
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// The slug a port gets when none is given: readable, stable for the same tenant, agent and
/// port, and unlikely to collide across tenants. Uniqueness is still checked on write.
pub fn default_slug(tenant: &str, name: &str, port: u16) -> String {
    // FNV-1a: a fixed, dependency-free hash, so every node derives the same slug.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in tenant
        .bytes()
        .chain([0])
        .chain(name.bytes())
        .chain([0])
        .chain(port.to_string().bytes())
    {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    let mut tag = String::new();
    for _ in 0..6 {
        let d = (h % 36) as u8;
        tag.push(if d < 10 { b'0' + d } else { b'a' + d - 10 } as char);
        h /= 36;
    }
    let head: String = name.chars().take(40).collect();
    let head = head.trim_end_matches('-');
    format!("{head}-{port}-{tag}")
}

/// Checks `ports` and fills in missing slugs. Errors name every problem at once.
pub fn normalize(tenant: &str, name: &str, ports: &mut [PortSpec]) -> Result<(), Vec<String>> {
    let mut errors = vec![];
    if ports.len() > MAX_PORTS {
        errors.push(format!("at most {MAX_PORTS} ports per agent"));
    }
    let mut seen_ports = std::collections::HashSet::new();
    let mut seen_slugs = std::collections::HashSet::new();
    for p in ports.iter_mut() {
        if p.port == 0 {
            errors.push("port 0 is not a port".into());
        }
        if RESERVED_PORTS.contains(&p.port) {
            errors.push(format!(
                "port {} is the agent's egress proxy and can't be exposed",
                p.port
            ));
        }
        if !seen_ports.insert(p.port) {
            errors.push(format!("port {} is listed twice", p.port));
        }
        let slug = p
            .slug
            .get_or_insert_with(|| default_slug(tenant, name, p.port));
        if !valid_slug(slug) {
            errors.push(format!(
                "slug {slug:?} must be a DNS label: lowercase letters, digits and inner hyphens, at most 63"
            ));
        } else if !seen_slugs.insert(slug.clone()) {
            errors.push(format!("slug {slug:?} is used twice"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// A path segment a proxy must not forward: `.` and `..`, also percent-encoded, would let a
/// client climb out of the port's path into the agent's other routes after normalization.
pub fn climbs(path: &str) -> bool {
    path.split('/').any(|seg| {
        let s = seg.to_ascii_lowercase().replace("%2e", ".");
        s == "." || s == ".."
    }) || path.to_ascii_lowercase().contains("%2f")
        || path.contains('\\')
}

/// The slug a `Host` names under `domain`, if it names one.
pub fn slug_of(host: &str, domain: &str) -> Option<String> {
    let host = host.rsplit_once(':').map_or(host, |(h, p)| {
        if p.bytes().all(|b| b.is_ascii_digit()) {
            h
        } else {
            host
        }
    });
    let host = host.to_ascii_lowercase();
    let slug = host
        .strip_suffix(&domain.to_ascii_lowercase())?
        .strip_suffix('.')?;
    valid_slug(slug).then(|| slug.to_owned())
}

/// Whether an `Authorization` value carries a Basera token (`bsr_...`): never handed to an
/// agent, even on a public port whose app reads its own `Authorization`.
pub fn basera_token(value: &[u8]) -> bool {
    let v = value.trim_ascii();
    v.len() > 7
        && v[..7].eq_ignore_ascii_case(b"bearer ")
        && v[7..].trim_ascii().starts_with(b"bsr_")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn port(port: u16, slug: Option<&str>) -> PortSpec {
        PortSpec {
            port,
            slug: slug.map(str::to_owned),
            public: false,
        }
    }

    #[test]
    fn missing_slugs_are_filled_stably_and_differ_by_tenant() {
        let mut a = vec![port(8000, None), port(3000, Some("docs"))];
        normalize("acme", "web", &mut a).unwrap();
        let slug = a[0].slug.clone().unwrap();
        assert!(slug.starts_with("web-8000-"), "{slug}");
        assert!(valid_slug(&slug));
        assert_eq!(a[1].slug.as_deref(), Some("docs"));
        assert_eq!(slug, default_slug("acme", "web", 8000));
        assert_ne!(slug, default_slug("globex", "web", 8000));
        let long = "a".repeat(63);
        assert!(valid_slug(&default_slug("t", &long, 65535)));
    }

    #[test]
    fn bad_ports_and_slugs_are_named() {
        let mut bad = vec![
            port(0, None),
            port(3128, None),
            port(80, Some("Bad_Slug")),
            port(80, Some("ok")),
            port(81, Some("ok")),
        ];
        let errors = normalize("acme", "web", &mut bad).unwrap_err().join("\n");
        for want in [
            "port 0",
            "egress proxy",
            "Bad_Slug",
            "port 80 is listed twice",
            "\"ok\" is used twice",
        ] {
            assert!(errors.contains(want), "missing {want:?} in {errors}");
        }
        let mut many: Vec<PortSpec> = (1..=33).map(|p| port(p + 1000, None)).collect();
        assert!(normalize("acme", "web", &mut many).is_err());
    }

    #[test]
    fn climbing_paths_are_spotted() {
        for bad in [
            "/../tools/exec",
            "/a/..",
            "/%2e%2e/x",
            "/.%2E/x",
            "/./x",
            "/a%2fb",
            "/a\\..\\b",
        ] {
            assert!(climbs(bad), "{bad}");
        }
        for ok in [
            "/",
            "/index.html",
            "/a/b.c/d..e",
            "/.well-known/x",
            "/a?x=../y",
        ] {
            let path = ok.split('?').next().unwrap();
            assert!(!climbs(path), "{ok}");
        }
    }

    #[test]
    fn slugs_are_read_from_hosts_under_the_domain_only() {
        let d = "preview.example.com";
        assert_eq!(
            slug_of("docs.preview.example.com", d).as_deref(),
            Some("docs")
        );
        assert_eq!(
            slug_of("Docs.Preview.Example.com:8443", d).as_deref(),
            Some("docs")
        );
        assert_eq!(slug_of("preview.example.com", d), None);
        assert_eq!(
            slug_of("a.b.preview.example.com", d),
            None,
            "one label only"
        );
        assert_eq!(slug_of("docspreview.example.com", d), None);
        assert_eq!(slug_of("docs.example.com", d), None);
        assert_eq!(slug_of("-x.preview.example.com", d), None);
    }

    #[test]
    fn basera_tokens_are_recognised() {
        assert!(basera_token(b"Bearer bsr_abc_def"));
        assert!(basera_token(b"  bearer   bsr_x"));
        assert!(!basera_token(b"Bearer app-token"));
        assert!(!basera_token(b"bsr_abc"));
        assert!(!basera_token(b"Basic bsr_x"));
    }
}
