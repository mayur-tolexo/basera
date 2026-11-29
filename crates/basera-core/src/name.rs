use serde::{Deserialize, Serialize};
use std::fmt;

/// Names become path segments, cgroup names and hostnames, so they are held to
/// DNS-1123 label rules: no case folding, no dots, no traversal.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {kind} {value:?}: {reason}")]
pub struct InvalidName {
    pub kind: &'static str,
    pub value: String,
    pub reason: &'static str,
}

fn validate(kind: &'static str, value: &str) -> Result<(), InvalidName> {
    let err = |reason| InvalidName {
        kind,
        value: value.to_owned(),
        reason,
    };
    if value.is_empty() || value.len() > 63 {
        return Err(err("must be 1 to 63 characters"));
    }
    if !value
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(err("only lowercase letters, digits and '-' are allowed"));
    }
    if value.starts_with('-') || value.ends_with('-') {
        return Err(err("must start and end with a letter or digit"));
    }
    Ok(())
}

macro_rules! dns_label {
    ($ty:ident, $kind:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $ty(String);

        impl $ty {
            pub fn new(value: impl Into<String>) -> Result<Self, InvalidName> {
                let value = value.into();
                validate($kind, &value)?;
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $ty {
            type Error = InvalidName;
            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl From<$ty> for String {
            fn from(value: $ty) -> Self {
                value.0
            }
        }

        impl fmt::Display for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

dns_label!(TenantId, "tenant id");
dns_label!(AgentName, "agent name");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        let cases: &[(&str, bool)] = &[
            ("acme", true),
            ("a", true),
            ("team-7", true),
            (&"a".repeat(63), true),
            ("", false),
            (&"a".repeat(64), false),
            ("Acme", false),
            ("a.b", false),
            ("../etc", false),
            ("a/b", false),
            ("-a", false),
            ("a-", false),
            ("a_b", false),
        ];
        for (value, ok) in cases {
            assert_eq!(TenantId::new(*value).is_ok(), *ok, "{value:?}");
        }
    }

    #[test]
    fn serde_rejects_invalid() {
        assert!(serde_json::from_str::<AgentName>("\"ok-name\"").is_ok());
        assert!(serde_json::from_str::<AgentName>("\"Bad\"").is_err());
    }
}
