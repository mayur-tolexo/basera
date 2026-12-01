//! Which kinds exist and how to validate them. Built-in kinds are registered the same way as
//! `ResourceDefinition`s, so the extension path is the one the core itself uses.

use basera_api::kinds::schema_of;
use basera_api::{
    AgentClassSpec, AgentSpec, ApiResource, GROUP, PolicySpec, QuotaSpec, ResourceDefinitionSpec,
    RuntimeClassSpec, Scope, VERSION,
};
use basera_store::Store;
use jsonschema::Validator;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

pub const RD_KIND: &str = "ResourceDefinition";
pub const RD_PLURAL: &str = "resourcedefinitions";
pub const AGENT_KIND: &str = "Agent";

/// Kinds with rules beyond their schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Builtin {
    ResourceDefinition,
    Agent,
    AgentClass,
    RuntimeClass,
    Policy,
    Quota,
    RegistryCredential,
}

pub struct KindInfo {
    pub group: String,
    pub kind: String,
    pub plural: String,
    pub scope: Scope,
    pub versions: HashMap<String, Validator>,
    pub builtin: Option<Builtin>,
}

impl std::fmt::Debug for KindInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KindInfo")
            .field("group", &self.group)
            .field("kind", &self.kind)
            .field("plural", &self.plural)
            .field("versions", &self.versions.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// (group, plural) -> kind
type Kinds = HashMap<(String, String), Arc<KindInfo>>;

#[derive(Debug, Default)]
pub struct Registry {
    kinds: RwLock<Kinds>,
}

fn compile_schema(schema: &serde_json::Value) -> Result<Validator, String> {
    jsonschema::validator_for(schema).map_err(|e| e.to_string())
}

fn builtin(
    kind: &str,
    plural: &str,
    scope: Scope,
    schema: serde_json::Value,
    b: Builtin,
) -> Result<KindInfo, String> {
    Ok(KindInfo {
        group: GROUP.into(),
        kind: kind.into(),
        plural: plural.into(),
        scope,
        versions: HashMap::from([(VERSION.to_string(), compile_schema(&schema)?)]),
        builtin: Some(b),
    })
}

fn is_dns_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
}

/// Lowercase DNS subdomain: labels joined by dots, at most 253 characters.
pub fn is_dns_subdomain(s: &str) -> bool {
    s.len() <= 253 && s.split('.').all(is_dns_label)
}

fn is_version(s: &str) -> bool {
    let Some(rest) = s.strip_prefix('v') else {
        return false;
    };
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 || rest.starts_with('0') {
        return false;
    }
    let tail = &rest[digits..];
    tail.is_empty()
        || ["alpha", "beta"].iter().any(|p| {
            tail.strip_prefix(p)
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        })
}

/// Checks a definition and compiles its schemas. `name` is the object's metadata.name, which
/// must be `{plural}.{group}` so two definitions can never claim the same path.
pub fn compile(name: &str, spec: &ResourceDefinitionSpec) -> Result<KindInfo, Vec<String>> {
    let mut errs = vec![];
    if !is_dns_subdomain(&spec.group) || !spec.group.contains('.') {
        errs.push(format!(
            "group {:?} must be a lowercase DNS name with a dot, e.g. example.com",
            spec.group
        ));
    }
    if spec.group == GROUP || spec.group.ends_with(&format!(".{GROUP}")) {
        errs.push(format!("group {GROUP} is reserved for built-in kinds"));
    }
    let k = spec.kind.as_bytes();
    if k.is_empty()
        || k.len() > 63
        || !k[0].is_ascii_uppercase()
        || !k.iter().all(u8::is_ascii_alphanumeric)
    {
        errs.push(format!(
            "kind {:?} must be PascalCase letters and digits",
            spec.kind
        ));
    }
    let p = spec.plural.as_bytes();
    if p.is_empty()
        || p.len() > 63
        || !p[0].is_ascii_lowercase()
        || !p
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    {
        errs.push(format!(
            "plural {:?} must be lowercase letters and digits",
            spec.plural
        ));
    }
    let expected = format!("{}.{}", spec.plural, spec.group);
    if name != expected {
        errs.push(format!("metadata.name must be {expected:?}"));
    }
    if spec.versions.is_empty() {
        errs.push("at least one version is required".into());
    }
    let mut versions = HashMap::new();
    for v in &spec.versions {
        if !is_version(&v.name) {
            errs.push(format!(
                "version {:?} must look like v1, v1beta1 or v2alpha3",
                v.name
            ));
        }
        match compile_schema(&v.schema) {
            Ok(val) => {
                if versions.insert(v.name.clone(), val).is_some() {
                    errs.push(format!("version {:?} is listed twice", v.name));
                }
            }
            Err(e) => errs.push(format!("version {:?} schema: {e}", v.name)),
        }
    }
    if !errs.is_empty() {
        return Err(errs);
    }
    Ok(KindInfo {
        group: spec.group.clone(),
        kind: spec.kind.clone(),
        plural: spec.plural.clone(),
        scope: spec.scope,
        versions,
        builtin: None,
    })
}

impl Registry {
    /// Built-in kinds plus every stored definition.
    pub fn load(store: &Store) -> Result<Self, String> {
        let r = Registry::default();
        r.register(builtin(
            RD_KIND,
            RD_PLURAL,
            Scope::Platform,
            schema_of::<ResourceDefinitionSpec>(),
            Builtin::ResourceDefinition,
        )?)?;
        r.register(builtin(
            AGENT_KIND,
            "agents",
            Scope::Tenant,
            schema_of::<AgentSpec>(),
            Builtin::Agent,
        )?)?;
        for (kind, plural, scope, schema, b) in [
            (
                "AgentClass",
                "agentclasses",
                Scope::Tenant,
                schema_of::<AgentClassSpec>(),
                Builtin::AgentClass,
            ),
            (
                "RuntimeClass",
                "runtimeclasses",
                Scope::Platform,
                schema_of::<RuntimeClassSpec>(),
                Builtin::RuntimeClass,
            ),
            (
                "Policy",
                "policies",
                Scope::Tenant,
                schema_of::<PolicySpec>(),
                Builtin::Policy,
            ),
            (
                "Quota",
                "quotas",
                Scope::Tenant,
                schema_of::<QuotaSpec>(),
                Builtin::Quota,
            ),
            (
                "RegistryCredential",
                "registrycredentials",
                Scope::Tenant,
                schema_of::<basera_api::RegistryCredentialSpec>(),
                Builtin::RegistryCredential,
            ),
        ] {
            r.register(builtin(kind, plural, scope, schema, b)?)?;
        }
        let (rds, _) = store
            .list_all("", GROUP, RD_KIND)
            .map_err(|e| e.to_string())?;
        for rd in rds {
            // A bad stored definition must not stop the daemon from starting; its kind is
            // simply not served until an admin fixes or deletes it.
            let result = serde_json::from_value::<ResourceDefinitionSpec>(rd.spec.clone())
                .map_err(|e| e.to_string())
                .and_then(|spec| compile(&rd.metadata.name, &spec).map_err(|e| e.join("; ")))
                .and_then(|info| r.register(info));
            if let Err(e) = result {
                tracing::warn!(definition = %rd.metadata.name, error = %e, "not serving definition");
            }
        }
        Ok(r)
    }

    fn write(&self) -> Result<std::sync::RwLockWriteGuard<'_, Kinds>, String> {
        self.kinds
            .write()
            .map_err(|_| "registry lock poisoned".to_string())
    }

    fn read(&self) -> Option<std::sync::RwLockReadGuard<'_, Kinds>> {
        self.kinds.read().ok()
    }

    /// Refuses a second plural for a kind already defined in the same group: the store keys
    /// objects by (group, kind), so two plurals would share one set of objects.
    pub fn check_conflict(&self, info: &KindInfo) -> Result<(), String> {
        let kinds = self.read().ok_or("registry lock poisoned")?;
        match kinds
            .values()
            .find(|k| k.group == info.group && k.kind == info.kind && k.plural != info.plural)
        {
            Some(k) => Err(format!(
                "kind {} in group {} is already served as {:?}",
                info.kind, info.group, k.plural
            )),
            None => Ok(()),
        }
    }

    pub fn register(&self, info: KindInfo) -> Result<(), String> {
        self.check_conflict(&info)?;
        self.write()?
            .insert((info.group.clone(), info.plural.clone()), Arc::new(info));
        Ok(())
    }

    pub fn unregister(&self, group: &str, plural: &str) -> Result<(), String> {
        self.write()?.remove(&(group.to_owned(), plural.to_owned()));
        Ok(())
    }

    pub fn lookup(&self, group: &str, plural: &str) -> Option<Arc<KindInfo>> {
        self.read()?
            .get(&(group.to_owned(), plural.to_owned()))
            .cloned()
    }

    pub fn discovery(&self) -> Vec<ApiResource> {
        let Some(kinds) = self.read() else {
            return vec![];
        };
        let mut out: Vec<_> = kinds
            .values()
            .flat_map(|k| {
                k.versions.keys().map(|v| ApiResource {
                    group: k.group.clone(),
                    version: v.clone(),
                    kind: k.kind.clone(),
                    plural: k.plural.clone(),
                    scope: k.scope,
                })
            })
            .collect();
        out.sort_by(|a, b| {
            (&a.group, &a.plural, &a.version).cmp(&(&b.group, &b.plural, &b.version))
        });
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions() {
        for (v, ok) in [
            ("v1", true),
            ("v1beta1", true),
            ("v2alpha3", true),
            ("v0", false),
            ("v1beta", false),
            ("1", false),
            ("v1gamma1", false),
            ("v01", false),
        ] {
            assert_eq!(is_version(v), ok, "{v}");
        }
    }

    #[test]
    fn subdomains() {
        for (s, ok) in [
            ("example.com", true),
            ("a-b.example.com", true),
            ("Example.com", false),
            ("a..b", false),
            ("-a.b", false),
            ("", false),
        ] {
            assert_eq!(is_dns_subdomain(s), ok, "{s}");
        }
    }
}
