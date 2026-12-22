use serde::{Deserialize, Serialize};

/// When a start asks an image's registry what its reference names, as `imagePullPolicy` does
/// for a Kubernetes pod.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum ImagePullPolicy {
    /// Every start asks the registry and pulls when the tag has moved; it fails if the registry
    /// can't answer. A digest reference never changes, so it is never asked.
    Always,
    /// Pulled once; the node's cache serves later starts.
    IfNotPresent,
    /// Only the node's cache: a start fails if the image isn't in it.
    Never,
}

impl ImagePullPolicy {
    /// The policy for `reference` when none is set: `Always` for `:latest` or no tag, else
    /// `IfNotPresent`.
    pub fn default_for(reference: &str) -> Self {
        if reference.contains('@') {
            return Self::IfNotPresent;
        }
        let name = reference.rsplit('/').next().unwrap_or(reference);
        match name.split_once(':') {
            Some((_, tag)) if tag != "latest" => Self::IfNotPresent,
            _ => Self::Always,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ImagePullPolicy::{self, *};

    #[test]
    fn latest_and_untagged_default_to_always() {
        for (r, want) in [
            ("python", Always),
            ("docker.io/library/python:latest", Always),
            ("registry.example.com:5000/app", Always),
            ("registry.example.com:5000/app:1.2", IfNotPresent),
            ("python:3.12", IfNotPresent),
            ("app@sha256:abc", IfNotPresent),
            ("app:latest@sha256:abc", IfNotPresent),
        ] {
            assert_eq!(ImagePullPolicy::default_for(r), want, "{r}");
        }
    }
}
