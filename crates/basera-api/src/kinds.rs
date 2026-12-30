use basera_core::{DesiredState, Phase, PolicyLayer};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub enum Scope {
    Platform,
    Tenant,
}

/// One entry of `GET /apis`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiResource {
    pub group: String,
    pub version: String,
    pub kind: String,
    pub plural: String,
    pub scope: Scope,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResourceDefinitionSpec {
    /// DNS-style API group, e.g. `example.com`. `basera.dev` is reserved.
    pub group: String,
    /// PascalCase kind, e.g. `Notebook`.
    pub kind: String,
    /// Lowercase plural used in paths, e.g. `notebooks`.
    pub plural: String,
    pub scope: Scope,
    /// Served versions, each with a JSON Schema for `spec`.
    pub versions: Vec<ResourceDefinitionVersion>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResourceDefinitionVersion {
    pub name: String,
    /// JSON Schema (2020-12) that every object's `spec` must satisfy.
    pub schema: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentSpec {
    /// Name of the AgentClass this agent is created from.
    pub class: String,
    #[serde(default)]
    pub state: DesiredState,
    /// The agent policy layer; it can only narrow the platform and tenant layers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<PolicyLayer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<Resources>,
    /// Idle time before the agent is parked, e.g. `1m`. On runtimes that can freeze, parking
    /// freezes the agent in place: processes and memory kept, thawed on the next call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_timeout: Option<String>,
    /// How long a frozen agent keeps its memory before it is fully suspended (processes
    /// stopped, files kept), e.g. `1h`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspend_after: Option<String>,
    /// An OCI image (`registry/repo:tag` or `@sha256:`) as the sandbox's root filesystem,
    /// overriding the class. Runtimes that can't run images refuse it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Commands run as root inside the sandbox, on a root filesystem of their own that keeps
    /// what they install across suspends, moves, snapshots and forks. Overrides the class.
    /// Needs a runtime that runs images (gvisor); without `image` the daemon's root image is
    /// used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<bool>,
    /// Where a cluster may place the agent, overriding the class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<Placement>,
    /// Ports the agent listens on that callers may reach from outside, as
    /// `<slug>.<preview domain>` or through the agent's `ports/{port}/proxy/`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<PortSpec>,
    /// Environment for this agent's commands, after the class's. Values are never journalled
    /// and are left out of reads by anyone but a platform admin; an entry written without a
    /// value keeps the value already stored.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<EnvVar>,
    /// A program and its arguments started as a background process, in `/workspace` with the
    /// agent's env, each time the agent boots fresh; never restarted when it exits. A resume
    /// from memory keeps the one already running. A change applies at the next fresh start.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command: Vec<String>,
    /// A `RegistryCredential` in the agent's tenant to pull `image` with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_pull_secret: Option<String>,
    /// When a fresh start asks the registry about the agent's image: `Always`, `IfNotPresent` or
    /// `Never`, overriding the class. Unset: `Always` for `:latest` or no tag, else
    /// `IfNotPresent`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_pull_policy: Option<basera_core::ImagePullPolicy>,
    /// Starts a new agent from another agent's named snapshot: its files, and its memory on
    /// runtimes that checkpoint. Read only when the agent is created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<ForkFrom>,
    /// How the agent's named snapshots are kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshots: Option<SnapshotRetention>,
    /// An X display the agent's programs draw on (`DISPLAY=:1`), seen and driven through the
    /// agent's `display` calls, overriding the class. Needs a runtime with displays
    /// (gvisor) and at least 512Mi of memory; applies at the next fresh start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<crate::display::DisplaySpec>,
    /// What the agent's calls leave behind beyond the journal, replacing the class's: with
    /// `display`, each display call becomes a step with the screen before and after it. Applies
    /// to the next call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recording: Option<crate::recording::RecordingSpec>,
    /// Allowed TCP connections to these hosts go through a configured upstream proxy,
    /// replacing the class's routes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub egress_routes: Vec<EgressRoute>,
}

/// Hosts an agent reaches through one of the daemon's upstream proxies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EgressRoute {
    /// Names, `*.example.com` or `*`; never addresses.
    pub hosts: Vec<String>,
    /// The upstream's name in the daemon's `[egress.upstreams]`.
    pub via: String,
}

/// One environment variable of an agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnvVar {
    /// A POSIX name: letters, digits and `_`, not starting with a digit.
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

/// Credentials for pulling images from one private registry, scoped to a tenant. The password
/// is never journalled and is left out of reads by anyone but a platform admin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegistryCredentialSpec {
    /// The registry host as written in image references, e.g. `registry.example.com`.
    pub registry: String,
    pub username: String,
    /// A password or token. Written without one, the stored password is kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
}

/// A port inside the agent, reachable from outside.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PortSpec {
    pub port: u16,
    /// A DNS label, unique on the daemon or cluster. Derived from tenant, agent and port when
    /// omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slug: Option<String>,
    /// Reachable without credentials. For a platform edge that does its own authentication.
    #[serde(default, skip_serializing_if = "is_false")]
    pub public: bool,
}

fn is_false(b: &bool) -> bool {
    !b
}

/// The snapshot a forked agent starts from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForkFrom {
    /// The agent the snapshot belongs to, in the same tenant.
    pub agent: String,
    /// The snapshot's name; without one, the agent as it is now is snapshotted for the fork and
    /// that snapshot deleted once the fork has it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,
}

/// The most copies one `forks` call makes.
pub const MAX_FORKS: u32 = 32;

/// `POST agents/{name}/forks`: `count` copies of the agent, from one snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForksRequest {
    /// 1 to 32.
    pub count: u32,
    /// The agent's snapshot to fork from; without one, the call saves the agent as it is now,
    /// memory included, forks every copy from that, and deletes it once they have it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,
    /// The copies are named `<prefix>-1` to `<prefix>-<count>`; the agent's name when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    /// Start every copy at once (the default), rather than on its first call.
    #[serde(default = "yes")]
    pub running: bool,
}

fn yes() -> bool {
    true
}

impl ForksRequest {
    /// The copies' names, or why the request can't make them.
    pub fn names(&self, agent: &str) -> Result<Vec<String>, String> {
        if !(1..=MAX_FORKS).contains(&self.count) {
            return Err(format!("count is 1 to {MAX_FORKS}"));
        }
        let prefix = self.prefix.as_deref().unwrap_or(agent);
        (1..=self.count)
            .map(|i| {
                let n = format!("{prefix}-{i}");
                basera_core::AgentName::new(&n)
                    .map(|_| n)
                    .map_err(|e| format!("copy name: {e}"))
            })
            .collect()
    }
}

/// The spec a fork of an agent with spec `src` gets: the same, but starting from `snapshot`
/// (the agent as it is now when `None`), with its own port slugs and no desired state.
pub fn fork_spec(
    src: &serde_json::Value,
    agent: &str,
    snapshot: Option<&str>,
) -> serde_json::Value {
    let mut spec = src.clone();
    if let Some(s) = spec.as_object_mut() {
        s.remove("state");
    }
    if let Some(ports) = spec.get_mut("ports").and_then(|p| p.as_array_mut()) {
        for p in ports.iter_mut().filter_map(|p| p.as_object_mut()) {
            p.remove("slug");
        }
    }
    spec["from"] = match snapshot {
        Some(s) => serde_json::json!({"agent": agent, "snapshot": s}),
        None => serde_json::json!({"agent": agent}),
    };
    spec
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SnapshotRetention {
    /// The most named snapshots to keep: each new one deletes the oldest beyond it. Unset keeps
    /// every snapshot until it is deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep: Option<u32>,
}

/// A named snapshot of an agent, as the snapshot endpoints report it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotInfo {
    pub snapshot: String,
    /// Bytes stored.
    pub size: u64,
    /// Whether it holds the agent's memory and processes, not only its files.
    pub memory: bool,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

/// Where a cluster places agents, within the tenant's pools.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Placement {
    /// Labels a chunk must carry, all of them, e.g. `{"accel": "gpu"}`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub selector: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Resources {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
    /// The workspace's size, e.g. `10Gi`: writes past it fail with "no space left on device".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<String>,
    /// What a root agent may write outside its workspace (packages it installs), e.g. `10Gi`;
    /// the daemon's `[agents] root_disk` when unset. Root agents only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_disk: Option<String>,
    /// Whole devices by class, e.g. `{"nvidia.com/gpu": 1}` (RFC-0007): the agent gets that
    /// many, attached for its sandbox's life, or doesn't start (`409 accelerators_unavailable`).
    /// gvisor only. Agents with accelerators always start cold and suspend with their files only.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub accelerators: std::collections::BTreeMap<String, u32>,
}

impl Resources {
    /// Why `accelerators` is malformed, one line per problem: each class is `<domain>/<name>`
    /// and asks for at least one device.
    pub fn accelerator_errors(&self) -> Vec<String> {
        self.accelerators
            .iter()
            .filter_map(|(class, n)| {
                let well_formed = class.split_once('/').is_some_and(|(domain, name)| {
                    domain.contains('.')
                        && !name.is_empty()
                        && !name.contains('/')
                        && class.len() <= 253
                        && class.chars().all(|c| {
                            c.is_ascii_lowercase()
                                || c.is_ascii_digit()
                                || matches!(c, '.' | '-' | '/' | '_')
                        })
                });
                if !well_formed {
                    Some(format!(
                        "resources.accelerators: {class:?} is not a class like nvidia.com/gpu"
                    ))
                } else if *n == 0 {
                    Some(format!(
                        "resources.accelerators: {class} asks for no devices; leave it out"
                    ))
                } else {
                    None
                }
            })
            .collect()
    }
}

/// What a running agent has now, which can trail its spec until the next start.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResourceStatus {
    pub applied: Resources,
    /// Fields of `spec.resources` that take effect at the next start.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentStatus {
    pub phase: Phase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Filled in on reads of a running agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<ResourceStatus>,
    /// On reads of a running agent: the image its root filesystem is, as `reference@digest`,
    /// or `host` when it runs on the host's directories.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// On reads of a running agent with accelerators: the devices it holds, by class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accelerators: Option<std::collections::BTreeMap<String, Vec<String>>>,
}

/// JSON Schema for `T`, as served to validators and clients.
pub fn schema_of<T: JsonSchema>() -> Value {
    schemars::schema_for!(T).to_value()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_schema_is_strict() {
        let s = schema_of::<AgentSpec>();
        assert_eq!(s["additionalProperties"], false);
        assert_eq!(s["required"], serde_json::json!(["class"]));
    }

    #[test]
    fn an_agents_own_routes_replace_its_classs() {
        let class: AgentClassSpec = serde_json::from_value(serde_json::json!({
            "runtimeClass": "gvisor",
            "egressRoutes": [{"hosts": ["*"], "via": "corp"}]
        }))
        .unwrap();
        let inherits = agent(serde_json::json!({"class": "c"}));
        assert_eq!(inherits.egress_routes(&class)[0].via, "corp");
        let own = agent(serde_json::json!({
            "class": "c",
            "egressRoutes": [{"hosts": ["api.example.com"], "via": "creds"}]
        }));
        let routes = own.egress_routes(&class);
        assert_eq!((routes.len(), routes[0].via.as_str()), (1, "creds"));
    }

    #[test]
    fn only_an_agent_has_a_command() {
        let a: AgentSpec = serde_json::from_value(
            serde_json::json!({"class": "c", "command": ["serve", "-p", "80"]}),
        )
        .unwrap();
        assert_eq!(a.command, ["serve", "-p", "80"]);
        assert_eq!(
            schema_of::<AgentSpec>()["properties"]["command"]["type"],
            "array"
        );
        assert!(
            serde_json::to_value(agent(serde_json::json!({"class": "c"})))
                .unwrap()
                .get("command")
                .is_none(),
            "left out when empty"
        );
        assert!(
            schema_of::<AgentClassSpec>()["properties"]
                .get("command")
                .is_none()
        );
        assert!(
            serde_json::from_value::<AgentClassSpec>(
                serde_json::json!({"runtimeClass": "gvisor", "command": ["serve"]})
            )
            .is_err()
        );
        let c = class(serde_json::json!({"runtimeClass": "gvisor", "warmPool": 1}));
        assert!(a.takes_warm_slot(&c), "a slot booted fresh starts it");
    }

    #[test]
    fn agent_spec_defaults_to_running() {
        let a: AgentSpec = serde_json::from_str(r#"{"class":"python-dev"}"#).unwrap();
        assert_eq!(a.state, DesiredState::Running);
    }

    fn class(v: serde_json::Value) -> AgentClassSpec {
        serde_json::from_value(v).unwrap()
    }

    fn agent(v: serde_json::Value) -> AgentSpec {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn an_agent_repeating_its_class_takes_a_warm_slot() {
        let c = class(serde_json::json!({
            "runtimeClass": "gvisor", "warmPool": 4, "image": "img:1", "root": true,
            "policy": {"net": []},
            "resources": {"cpu": "500m", "memory": "2048Mi", "disk": "10Gi"},
        }));
        let same = agent(serde_json::json!({
            "class": "c", "image": "img:1", "root": true, "policy": {"net": []},
            "resources": {"cpu": "500m", "memory": "2048Mi", "disk": "10Gi"},
            "idleTimeout": "off", "suspendAfter": "off",
        }));
        assert!(same.takes_warm_slot(&c), "the class's own values");
        assert!(
            agent(serde_json::json!({"class": "c"})).takes_warm_slot(&c),
            "nothing set"
        );
        assert!(
            agent(serde_json::json!({"class": "c", "resources": {"memory": "2048Mi"}}))
                .takes_warm_slot(&c),
            "some of the class's resources"
        );
    }

    #[test]
    fn an_agent_differing_from_its_class_boots_its_own() {
        let c = class(serde_json::json!({
            "runtimeClass": "gvisor", "warmPool": 4, "image": "img:1", "root": true,
            "resources": {"cpu": "500m", "memory": "2048Mi", "disk": "10Gi"},
        }));
        for (why, v) in [
            ("image", serde_json::json!({"class": "c", "image": "img:2"})),
            ("root", serde_json::json!({"class": "c", "root": false})),
            (
                "policy",
                serde_json::json!({"class": "c", "policy": {"net": []}}),
            ),
            (
                "memory",
                serde_json::json!({"class": "c", "resources": {"memory": "4Gi"}}),
            ),
            (
                "disk",
                serde_json::json!({"class": "c", "resources": {"disk": "20Gi"}}),
            ),
            (
                "root disk",
                serde_json::json!({"class": "c", "resources": {"rootDisk": "5Gi"}}),
            ),
            (
                "pull secret",
                serde_json::json!({"class": "c", "imagePullSecret": "s"}),
            ),
            (
                "asleep",
                serde_json::json!({"class": "c", "state": "Suspended"}),
            ),
            (
                "display",
                serde_json::json!({"class": "c", "display": {"width": 800, "height": 600}}),
            ),
        ] {
            assert!(!agent(v).takes_warm_slot(&c), "{why}");
        }
        let no_pool = class(serde_json::json!({"runtimeClass": "gvisor"}));
        assert!(!agent(serde_json::json!({"class": "c"})).takes_warm_slot(&no_pool));
    }

    #[test]
    fn agents_with_accelerators_never_take_a_warm_slot() {
        let c = class(serde_json::json!({"runtimeClass": "gvisor", "warmPool": 2}));
        let gpu = agent(
            serde_json::json!({"class": "c", "resources": {"accelerators": {"nvidia.com/gpu": 1}}}),
        );
        assert!(!gpu.takes_warm_slot(&c));
        let gpu_class = class(
            serde_json::json!({"runtimeClass": "gvisor", "warmPool": 2, "resources": {"accelerators": {"nvidia.com/gpu": 1}}}),
        );
        let plain = agent(serde_json::json!({"class": "c"}));
        assert!(
            !plain.takes_warm_slot(&gpu_class),
            "the class's devices count too"
        );
        assert_eq!(plain.accelerators(&gpu_class)["nvidia.com/gpu"], 1);
        assert_eq!(gpu.accelerators(&gpu_class)["nvidia.com/gpu"], 1);
        let own = agent(
            serde_json::json!({"class": "c", "resources": {"accelerators": {"example.com/npu": 2}}}),
        );
        assert_eq!(
            own.accelerators(&gpu_class),
            [("example.com/npu".to_owned(), 2)].into(),
            "its own map replaces the class's"
        );
    }

    #[test]
    fn accelerator_classes_are_checked() {
        let r = |v: serde_json::Value| -> Resources { serde_json::from_value(v).unwrap() };
        assert!(
            r(serde_json::json!({"accelerators": {"nvidia.com/gpu": 2}}))
                .accelerator_errors()
                .is_empty()
        );
        let bad = r(serde_json::json!({"accelerators": {"gpu": 1, "nvidia.com/gpu": 0, "Nvidia.com/GPU": 1, "a.b/c/d": 1}}))
            .accelerator_errors();
        assert_eq!(bad.len(), 4, "{bad:?}");
        assert!(
            serde_json::from_value::<Resources>(
                serde_json::json!({"accelerators": {"nvidia.com/gpu": -1}})
            )
            .is_err()
        );
    }

    #[test]
    fn a_class_with_a_display_keeps_slots_for_agents_that_want_it() {
        let c = class(serde_json::json!({
            "runtimeClass": "gvisor", "warmPool": 1, "display": {"width": 1024, "height": 768},
        }));
        assert!(agent(serde_json::json!({"class": "c"})).takes_warm_slot(&c));
        assert!(
            agent(serde_json::json!({"class": "c", "display": {"width": 1024, "height": 768}}))
                .takes_warm_slot(&c),
            "the class's own size"
        );
        assert!(
            !agent(serde_json::json!({"class": "c", "display": {}})).takes_warm_slot(&c),
            "the default size differs"
        );
        let own = agent(serde_json::json!({"class": "c", "display": {"width": 640}}));
        assert_eq!(
            own.display(&c).map(|d| (d.width, d.height)),
            Some((640, 720))
        );
        assert_eq!(
            agent(serde_json::json!({"class": "c"}))
                .display(&c)
                .map(|d| d.width),
            Some(1024)
        );
        let plain = class(serde_json::json!({"runtimeClass": "gvisor", "warmPool": 1}));
        assert!(
            !agent(serde_json::json!({"class": "c", "display": {}})).takes_warm_slot(&plain),
            "a slot booted without one"
        );
    }

    #[test]
    fn image_pull_policy_takes_the_three_values_and_the_agent_wins() {
        for v in ["Always", "IfNotPresent", "Never"] {
            let a = agent(serde_json::json!({"class": "c", "imagePullPolicy": v}));
            assert_eq!(serde_json::to_value(a.image_pull_policy).unwrap(), v);
            class(serde_json::json!({"runtimeClass": "gvisor", "imagePullPolicy": v}));
        }
        for bad in ["always", "Sometimes", ""] {
            let e = serde_json::from_value::<AgentSpec>(
                serde_json::json!({"class": "c", "imagePullPolicy": bad}),
            )
            .unwrap_err();
            assert!(e.to_string().contains("IfNotPresent"), "{bad}: {e}");
        }
        use basera_core::ImagePullPolicy::*;
        let c = class(serde_json::json!({"runtimeClass": "gvisor", "imagePullPolicy": "Never"}));
        assert_eq!(
            agent(serde_json::json!({"class": "c"})).image_pull_policy(&c, "img:latest"),
            Never
        );
        assert_eq!(
            agent(serde_json::json!({"class": "c", "imagePullPolicy": "Always"}))
                .image_pull_policy(&c, "img:1"),
            Always
        );
        let plain = class(serde_json::json!({"runtimeClass": "gvisor"}));
        let a = agent(serde_json::json!({"class": "c"}));
        assert_eq!(a.image_pull_policy(&plain, "img:latest"), Always);
        assert_eq!(a.image_pull_policy(&plain, "img:1"), IfNotPresent);
    }

    #[test]
    fn a_warm_slot_is_taken_only_with_the_classs_pull_policy() {
        let c =
            class(serde_json::json!({"runtimeClass": "gvisor", "warmPool": 1, "image": "img:1"}));
        let with = |p: &str| agent(serde_json::json!({"class": "c", "imagePullPolicy": p}));
        assert!(
            with("IfNotPresent").takes_warm_slot(&c),
            "the class's default"
        );
        assert!(!with("Always").takes_warm_slot(&c));
        assert!(!with("Never").takes_warm_slot(&c));
        let latest = class(
            serde_json::json!({"runtimeClass": "gvisor", "warmPool": 1, "image": "img:latest"}),
        );
        assert!(with("Always").takes_warm_slot(&latest));
        let set = class(
            serde_json::json!({"runtimeClass": "gvisor", "warmPool": 1, "image": "img:latest", "imagePullPolicy": "Never"}),
        );
        assert!(agent(serde_json::json!({"class": "c"})).takes_warm_slot(&set));
        assert!(!with("Always").takes_warm_slot(&set));
        let root =
            class(serde_json::json!({"runtimeClass": "gvisor", "warmPool": 1, "root": true}));
        assert!(
            !with("Never").takes_warm_slot(&root),
            "the root image's default is unknown"
        );
    }

    #[test]
    fn root_false_matches_a_class_without_root() {
        let c = class(serde_json::json!({"runtimeClass": "gvisor", "warmPool": 1}));
        assert!(agent(serde_json::json!({"class": "c", "root": false})).takes_warm_slot(&c));
        assert!(!agent(serde_json::json!({"class": "c", "root": true})).takes_warm_slot(&c));
    }
}

impl AgentSpec {
    /// Whether this agent can take a warm slot of `class` (RFC-0005): the class keeps a pool and
    /// what the agent sets that a slot fixed when it booted is the class's own value. One created
    /// asleep (a fork or a restore) comes back from its snapshot instead.
    pub fn takes_warm_slot(&self, class: &AgentClassSpec) -> bool {
        fn same<T: PartialEq>(mine: &Option<T>, class: &Option<T>) -> bool {
            mine.is_none() || mine == class
        }
        let resources = self.resources.as_ref().is_none_or(|r| {
            let c = class.resources.clone().unwrap_or_default();
            same(&r.cpu, &c.cpu)
                && same(&r.memory, &c.memory)
                && same(&r.disk, &c.disk)
                && same(&r.root_disk, &c.root_disk)
        });
        // A warm slot booted without devices, and gVisor can't add one to a running sandbox.
        let devices = self.accelerators(class);
        class.warm_pool.unwrap_or(0) > 0
            && devices.is_empty()
            && same(&self.policy, &class.policy)
            && resources
            && same(&self.image, &class.image)
            && self.root.unwrap_or(class.root.unwrap_or(false)) == class.root.unwrap_or(false)
            && self.image_pull_secret.is_none()
            && self.state != basera_core::DesiredState::Suspended
            && same(&self.display, &class.display)
            && self.pulls_as_class(class)
            // A class's slots are either fresh boots or its saved state: an agent takes one only
            // when it asks to start from that state, and only then.
            && self.from == class.warm_from
    }

    /// The display this agent asks for: its own, else its class's.
    pub fn display(&self, class: &AgentClassSpec) -> Option<crate::display::DisplaySpec> {
        self.display.clone().or_else(|| class.display.clone())
    }

    /// The pull policy for `image`, this agent's root filesystem: its own, else its class's,
    /// else the default for `image`.
    pub fn image_pull_policy(
        &self,
        class: &AgentClassSpec,
        image: &str,
    ) -> basera_core::ImagePullPolicy {
        self.image_pull_policy
            .or(class.image_pull_policy)
            .unwrap_or_else(|| basera_core::ImagePullPolicy::default_for(image))
    }

    fn pulls_as_class(&self, class: &AgentClassSpec) -> bool {
        match self.image.as_deref().or(class.image.as_deref()) {
            Some(image) => {
                let class_policy = class
                    .image_pull_policy
                    .unwrap_or_else(|| basera_core::ImagePullPolicy::default_for(image));
                self.image_pull_policy(class, image) == class_policy
            }
            // The daemon's root image, unknown here: only the class's own setting is known to match.
            None => {
                self.image_pull_policy.is_none()
                    || self.image_pull_policy == class.image_pull_policy
            }
        }
    }

    /// How this agent is recorded: its own, else its class's.
    pub fn recording(&self, class: &AgentClassSpec) -> Option<crate::recording::RecordingSpec> {
        self.recording.clone().or_else(|| class.recording.clone())
    }

    /// The routes this agent's connections take: its own, else its class's.
    pub fn egress_routes(&self, class: &AgentClassSpec) -> Vec<EgressRoute> {
        match self.egress_routes.is_empty() {
            true => class.egress_routes.clone(),
            false => self.egress_routes.clone(),
        }
    }

    /// The devices this agent asks for: its own, else its class's.
    pub fn accelerators(&self, class: &AgentClassSpec) -> std::collections::BTreeMap<String, u32> {
        let own = self.resources.as_ref().map(|r| &r.accelerators);
        match own.filter(|a| !a.is_empty()) {
            Some(a) => a.clone(),
            None => class
                .resources
                .as_ref()
                .map(|r| r.accelerators.clone())
                .unwrap_or_default(),
        }
    }
}

/// The key a chunk reports its free warm slots under, and placement looks them up by.
pub fn warm_key(tenant: &str, class: &str) -> String {
    format!("{tenant}/{class}")
}

/// How an agent's traffic reaches its egress gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum EgressMode {
    /// Proxy-aware clients only, through `HTTP(S)_PROXY`.
    #[default]
    Proxy,
    /// Every TCP connection and UDP datagram, with no client configuration.
    Transparent,
}

/// A template for agents: which runtime, how much of the machine, and the default agent policy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentClassSpec {
    /// Name of the RuntimeClass, e.g. `light`.
    pub runtime_class: String,
    /// How this class's agents reach the network their policy allows: `proxy` (the default) or
    /// `transparent`, every protocol through the gateway (RFC-0017).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress: Option<EgressMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<Resources>,
    /// The agent layer for agents that do not set their own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<PolicyLayer>,
    /// Idle time before an agent is parked (frozen where the runtime can), e.g. `1m`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_timeout: Option<String>,
    /// How long a frozen agent keeps its memory before it is fully suspended, e.g. `1h`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspend_after: Option<String>,
    /// An OCI image as the root filesystem of this class's agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// When a fresh start asks the registry about the image (see `AgentSpec.imagePullPolicy`);
    /// its warm slots boot with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_pull_policy: Option<basera_core::ImagePullPolicy>,
    /// This class's agents run commands as root on a root filesystem of their own that keeps
    /// what they install (see `AgentSpec.root`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<bool>,
    /// What happens when an agent's sandbox dies (crash, OOM kill): `OnDemand` (the default)
    /// starts it again on the next call, `Always` restarts it at once with backoff, `Never`
    /// leaves it `Failed` until the agent is updated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_policy: Option<RestartPolicy>,
    /// Environment for every command, as `KEY=VALUE`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<String>,
    /// Default `egressRoutes` for agents that set none of their own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub egress_routes: Vec<EgressRoute>,
    /// In a cluster, whether a call to a suspended agent wakes it (the default) or is refused
    /// until the agent is resumed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_on_call: Option<bool>,
    /// Where a cluster may place this class's agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<Placement>,
    /// Sandboxes kept booted for new agents: per daemon, or in total across a cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_pool: Option<u32>,
    /// With `warmPool`: keep none once no slot is claimed or missed for this long (e.g. `1h`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = r"^[1-9][0-9]{0,8}(ms|s|m|h)?$"))]
    pub warm_idle_after: Option<String>,
    /// In a cluster, how this class's agents keep a durable copy while they run (RFC-0009).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durability: Option<Durability>,
    /// A display for this class's agents (see `AgentSpec.display`); its warm slots boot with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<crate::display::DisplaySpec>,
    /// A named snapshot of an agent in the same tenant that this class's warm slots are restored
    /// from, instead of booted fresh: its files, memory and, with a display, its open windows.
    /// An agent of the class created with the same `from` starts from such a slot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_from: Option<ForkFrom>,
    /// How this class's agents are recorded (see `AgentSpec.recording`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recording: Option<crate::recording::RecordingSpec>,
}

impl AgentClassSpec {
    /// Why `warm_from` can't be, if it can't: it names a snapshot, never the agent as it is.
    pub fn warm_from_error(&self) -> Option<&'static str> {
        match &self.warm_from {
            Some(f) if f.snapshot.is_none() => {
                Some("warmFrom names a snapshot: slots are restored from a saved state")
            }
            _ => None,
        }
    }
}

/// See [`AgentClassSpec::durability`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Durability {
    /// How often a running agent's changed files are backed up to the snapshot store, without
    /// pausing it, e.g. `15m`; `off` takes none. Unset: the chunk's `[agents] backup_every`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = r"^(off|never|[0-9]+(ms|s|m|h)?)$"))]
    pub backup_every: Option<String>,
}

/// See [`AgentClassSpec::restart_policy`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum RestartPolicy {
    #[default]
    OnDemand,
    Always,
    Never,
}

/// A configured sandbox driver. The daemon writes `status` from what the driver reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeClassSpec {
    /// The driver, e.g. `light`.
    pub driver: String,
    /// Refuse to start agents if the kernel's Landlock ABI is lower.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_landlock_abi: Option<u32>,
}

/// One policy layer. A tenant's layer is its Policy named `default`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PolicySpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs: Option<Vec<basera_core::FsRule>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net: Option<Vec<basera_core::NetRule>>,
}

impl From<PolicySpec> for PolicyLayer {
    fn from(p: PolicySpec) -> Self {
        PolicyLayer {
            fs: p.fs,
            net: p.net,
        }
    }
}

/// Limits for one tenant. The tenant's Quota named `default` applies; only platform admins may
/// write it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QuotaSpec {
    /// Most agents the tenant may have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_agents: Option<u32>,
    /// Most agents with a sandbox (running or frozen) at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_running: Option<u32>,
    /// Most accelerator devices of each class the tenant's agents hold at once, e.g.
    /// `{"nvidia.com/gpu": 4}`. A class not listed is not limited.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub max_accelerators: std::collections::BTreeMap<String, u32>,
}
