//! Kubernetes-style quantities.

/// `500m`, `2`, `1.5` CPUs as millicores.
pub fn parse_cpu(s: &str) -> Option<u64> {
    if let Some(m) = s.strip_suffix('m') {
        return m.parse().ok();
    }
    s.parse::<f64>()
        .ok()
        .filter(|v| *v > 0.0)
        .map(|v| (v * 1000.0).round() as u64)
}

/// `512Mi`, `1Gi`, `2G`, `1048576` as bytes.
/// `30s`, `10m`, `1h`, or plain seconds.
pub fn parse_duration(s: &str) -> Option<std::time::Duration> {
    // A platform in front that pauses agents itself turns Basera's own timers off.
    if s == "off" || s == "never" {
        return Some(std::time::Duration::MAX);
    }
    if let Some(ms) = s.strip_suffix("ms") {
        return ms.parse::<u64>().ok().map(std::time::Duration::from_millis);
    }
    let (n, mult) = match s.chars().last()? {
        's' => (&s[..s.len() - 1], 1),
        'm' => (&s[..s.len() - 1], 60),
        'h' => (&s[..s.len() - 1], 3600),
        _ => (s, 1),
    };
    n.parse::<u64>()
        .ok()
        .map(|n| std::time::Duration::from_secs(n * mult))
}

pub fn parse_memory(s: &str) -> Option<u64> {
    let units: [(&str, u64); 8] = [
        ("Ki", 1 << 10),
        ("Mi", 1 << 20),
        ("Gi", 1 << 30),
        ("Ti", 1 << 40),
        ("K", 1000),
        ("M", 1_000_000),
        ("G", 1_000_000_000),
        ("T", 1_000_000_000_000),
    ];
    for (u, mult) in units {
        if let Some(n) = s.strip_suffix(u) {
            return n.parse::<u64>().ok().and_then(|n| n.checked_mul(mult));
        }
    }
    s.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantities() {
        assert_eq!(parse_cpu("1500m"), Some(1500));
        assert_eq!(parse_cpu("2"), Some(2000));
        assert_eq!(parse_cpu("0"), None);
        assert_eq!(parse_memory("2Gi"), Some(2 << 30));
        assert_eq!(parse_memory("1G"), Some(1_000_000_000));
        assert_eq!(parse_memory("12"), Some(12));
        assert_eq!(parse_memory("x"), None);
    }
}
