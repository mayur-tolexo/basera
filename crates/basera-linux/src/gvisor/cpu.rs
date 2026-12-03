//! A CPU feature baseline: sandboxes see only these features, so a checkpoint taken on one node
//! restores on any node that has them all.

/// The baseline as gVisor reads it: names without spaces, comma-separated. `None` when nothing
/// is listed, since an empty annotation would hide every feature.
pub fn baseline(raw: Option<&str>) -> Option<String> {
    let names: Vec<&str> = raw?
        .split(',')
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .collect();
    (!names.is_empty()).then(|| names.join(","))
}

/// Features in `baseline` that `host` (`runsc cpu-features`) lacks: a misspelt name, or a node
/// the baseline wasn't computed from.
pub fn missing<'a>(baseline: &'a str, host: &str) -> Vec<&'a str> {
    let host: Vec<&str> = host.trim().split(',').collect();
    baseline.split(',').filter(|f| !host.contains(f)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_baseline_is_normalized_and_empty_means_none() {
        assert_eq!(
            baseline(Some(" sse4_2, avx2 ,")).as_deref(),
            Some("sse4_2,avx2")
        );
        assert_eq!(baseline(Some(" , ")), None, "would hide every feature");
        assert_eq!(baseline(None), None);
    }

    #[test]
    fn features_the_host_lacks_are_named() {
        assert_eq!(
            missing("sse4_2,avx2,avx512f", "fpu,sse4_2,avx2\n"),
            ["avx512f"]
        );
        assert!(missing("sse4_2", "sse4_2,avx2").is_empty());
    }
}
