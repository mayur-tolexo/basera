//! Secret fields of objects: an agent's `spec.env` values and a registry credential's password.
//! They are dropped from journal entries and from reads by anyone but a platform admin, and a
//! write that leaves one out keeps the stored value, so a read-modify-write can't erase it.

use serde_json::Value;

const AGENT: &str = "Agent";
const REGISTRY_CREDENTIAL: &str = "RegistryCredential";

/// Removes secret values from `spec`, in place, for an object of `kind`.
pub fn redact_spec(kind: &str, spec: &mut Value) {
    match kind {
        AGENT => {
            if let Some(env) = spec.get_mut("env").and_then(Value::as_array_mut) {
                for e in env {
                    if let Some(o) = e.as_object_mut() {
                        o.remove("value");
                    }
                }
            }
        }
        REGISTRY_CREDENTIAL => {
            if let Some(o) = spec.as_object_mut() {
                o.remove("password");
            }
        }
        _ => {}
    }
}

/// Fills secret values that `new` leaves out from `old`, the stored spec. Fails naming the
/// first secret that has no value in either.
pub fn keep_stored(kind: &str, new: &mut Value, old: Option<&Value>) -> Result<(), String> {
    match kind {
        AGENT => {
            let Some(env) = new.get_mut("env").and_then(Value::as_array_mut) else {
                return Ok(());
            };
            for e in env {
                let Some(o) = e.as_object_mut() else { continue };
                if o.contains_key("value") {
                    continue;
                }
                let name = o.get("name").and_then(Value::as_str).unwrap_or_default();
                let kept = old
                    .and_then(|s| s.get("env"))
                    .and_then(Value::as_array)
                    .and_then(|env| {
                        env.iter()
                            .find(|x| x.get("name").and_then(Value::as_str) == Some(name))
                    })
                    .and_then(|x| x.get("value"))
                    .cloned();
                match kept {
                    Some(v) => {
                        o.insert("value".into(), v);
                    }
                    None => return Err(format!("env {name} needs a value")),
                }
            }
            Ok(())
        }
        REGISTRY_CREDENTIAL => {
            let Some(o) = new.as_object_mut() else {
                return Ok(());
            };
            if o.contains_key("password") {
                return Ok(());
            }
            match old.and_then(|s| s.get("password")).cloned() {
                Some(p) => {
                    o.insert("password".into(), p);
                    Ok(())
                }
                None => Err("password is required".into()),
            }
        }
        _ => Ok(()),
    }
}

/// Whether `name` is a usable environment variable name.
pub fn valid_env_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn agent_env_values_are_redacted() {
        let mut spec = json!({"class": "default", "env": [{"name": "TOKEN", "value": "s3cret"}]});
        redact_spec("Agent", &mut spec);
        assert_eq!(
            spec,
            json!({"class": "default", "env": [{"name": "TOKEN"}]})
        );
    }

    #[test]
    fn registry_passwords_are_redacted() {
        let mut spec = json!({"registry": "r.example", "username": "u", "password": "p"});
        redact_spec("RegistryCredential", &mut spec);
        assert_eq!(spec, json!({"registry": "r.example", "username": "u"}));
    }

    #[test]
    fn other_kinds_are_untouched() {
        let mut spec = json!({"env": [{"name": "A", "value": "1"}], "password": "x"});
        let before = spec.clone();
        redact_spec("AgentClass", &mut spec);
        assert_eq!(spec, before);
    }

    #[test]
    fn a_write_without_a_value_keeps_the_stored_one() {
        let old =
            json!({"env": [{"name": "TOKEN", "value": "s3cret"}, {"name": "B", "value": "2"}]});
        let mut new = json!({"env": [{"name": "TOKEN"}, {"name": "B", "value": "3"}]});
        keep_stored("Agent", &mut new, Some(&old)).unwrap();
        assert_eq!(
            new,
            json!({"env": [{"name": "TOKEN", "value": "s3cret"}, {"name": "B", "value": "3"}]})
        );
    }

    #[test]
    fn a_new_variable_without_a_value_is_refused() {
        let mut new = json!({"env": [{"name": "TOKEN"}]});
        assert_eq!(
            keep_stored("Agent", &mut new, None).unwrap_err(),
            "env TOKEN needs a value"
        );
    }

    #[test]
    fn a_password_left_out_is_kept() {
        let old = json!({"registry": "r", "username": "u", "password": "p"});
        let mut new = json!({"registry": "r", "username": "u2"});
        keep_stored("RegistryCredential", &mut new, Some(&old)).unwrap();
        assert_eq!(new["password"], "p");
        let mut fresh = json!({"registry": "r", "username": "u"});
        assert!(keep_stored("RegistryCredential", &mut fresh, None).is_err());
    }

    #[test]
    fn env_names() {
        assert!(valid_env_name("PATH"));
        assert!(valid_env_name("_x1"));
        assert!(!valid_env_name("1A"));
        assert!(!valid_env_name("A-B"));
        assert!(!valid_env_name(""));
        assert!(!valid_env_name("A=B"));
    }
}
