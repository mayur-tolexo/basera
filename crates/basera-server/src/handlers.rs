use crate::error::ApiErr;
use crate::principal::Principal;
use crate::registry::{self, Builtin, KindInfo};
use crate::{AppState, watch};
use axum::Extension;
use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use basera_api::{AgentStatus, ApiResource, Object, ResourceDefinitionSpec, Scope};
use basera_core::{AgentName, Phase};
use basera_store::{Apply, Key, Outcome, Store};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

pub const DEFAULT_PAGE: i64 = 500;
pub const MAX_PAGE: i64 = 1000;

#[derive(Debug, Deserialize)]
pub struct KindPath {
    group: String,
    version: String,
    plural: String,
}

#[derive(Debug, Deserialize)]
pub struct ObjectPath {
    pub(crate) group: String,
    pub(crate) version: String,
    pub(crate) plural: String,
    pub(crate) name: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListQuery {
    #[serde(default)]
    watch: bool,
    resource_version: Option<i64>,
    limit: Option<i64>,
    /// Name of the last object of the previous page.
    #[serde(rename = "continue")]
    cont: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteQuery {
    resource_version: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventsQuery {
    #[serde(default)]
    since: i64,
    #[serde(default)]
    watch: bool,
    /// Reads the journal of a deleted object, which no longer resolves by name.
    uid: Option<String>,
    limit: Option<i64>,
}

fn page_size(limit: Option<i64>) -> Result<i64, ApiErr> {
    match limit {
        None => Ok(DEFAULT_PAGE),
        Some(n) if (1..=MAX_PAGE).contains(&n) => Ok(n),
        Some(_) => Err(ApiErr::bad_request(format!(
            "limit must be between 1 and {MAX_PAGE}"
        ))),
    }
}

pub async fn discovery(State(s): State<AppState>) -> Json<Vec<ApiResource>> {
    Json(s.registry.discovery())
}

pub(crate) fn kind(
    s: &AppState,
    group: &str,
    version: &str,
    plural: &str,
) -> Result<Arc<KindInfo>, ApiErr> {
    let info = s
        .registry
        .lookup(group, plural)
        .ok_or_else(|| ApiErr::not_found(format!("no resource {plural} in group {group}")))?;
    if !info.versions.contains_key(version) {
        return Err(ApiErr::not_found(format!(
            "{group} does not serve {plural} at version {version}"
        )));
    }
    Ok(info)
}

/// The store tenant for a request: platform kinds need a platform admin, tenant kinds always
/// use the caller's tenant.
pub fn tenant_for(p: &Principal, info: &KindInfo) -> Result<String, ApiErr> {
    match info.scope {
        Scope::Platform if p.platform_admin => Ok(String::new()),
        Scope::Platform => Err(ApiErr::forbidden(
            "forbidden",
            format!("{} is platform-scoped", info.plural),
        )),
        Scope::Tenant => p.tenant.as_ref().map(|t| t.to_string()).ok_or_else(|| {
            ApiErr::forbidden(
                "no_tenant",
                "caller has no tenant; set host.owner_tenant for local access",
            )
        }),
    }
}

fn store_key<'a>(info: &'a KindInfo, tenant: &'a str, name: &'a str) -> Key<'a> {
    Key {
        tenant,
        group: &info.group,
        kind: &info.kind,
        name,
    }
}

pub async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, ApiErr> + Send + 'static,
) -> Result<T, ApiErr> {
    tokio::task::spawn_blocking(f).await?
}

fn parse_rv(rv: Option<&str>) -> Result<Option<i64>, ApiErr> {
    match rv {
        None => Ok(None),
        // A malformed precondition must fail, not silently become an unconditional write.
        Some(s) => s
            .parse()
            .map(Some)
            .map_err(|_| ApiErr::bad_request(format!("resourceVersion {s:?} is not a number"))),
    }
}

pub async fn list(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(k): Path<KindPath>,
    Query(q): Query<ListQuery>,
) -> Result<Response, ApiErr> {
    let info = kind(&s, &k.group, &k.version, &k.plural)?;
    let tenant = tenant_for(&p, &info)?;
    if q.watch {
        return watch::kind(s, info, tenant, q.resource_version).await;
    }
    let limit = page_size(q.limit)?;
    let store = s.store.clone();
    let (items, head, more) = blocking(move || {
        Ok(store.list_page(&tenant, &info.group, &info.kind, q.cont.as_deref(), limit)?)
    })
    .await?;
    let last = items.last().map(|o| o.metadata.name.clone());
    let items: Vec<Object> = items
        .into_iter()
        .map(|o| reveal(&p, live_status(&s, o)))
        .collect();
    let mut body = json!({"resourceVersion": head.to_string(), "items": items});
    if more && let Some(last) = last {
        body["continue"] = json!(last);
    }
    Ok(Json(body).into_response())
}

/// A cluster router asked a chunk for an agent it doesn't hold: 421, so the router re-resolves.
fn not_here(p: &Principal, agents: bool, e: ApiErr) -> ApiErr {
    if p.cluster && agents && e.0 == StatusCode::NOT_FOUND {
        return ApiErr::new(
            StatusCode::MISDIRECTED_REQUEST,
            "agent_not_here",
            e.1.message,
        );
    }
    e
}

pub async fn get_one(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
) -> Result<Json<Object>, ApiErr> {
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let store = s.store.clone();
    let name = o.name.clone();
    let found = blocking(move || Ok(store.get(store_key(&info, &tenant, &name))?)).await?;
    let agents = info_is_agent(&s, &o);
    found
        .map(|o| Json(reveal(&p, live_status(&s, o))))
        .ok_or_else(|| {
            not_here(
                &p,
                agents,
                ApiErr::not_found(format!("{} not found", o.name)),
            )
        })
}

fn info_is_agent(s: &AppState, o: &ObjectPath) -> bool {
    kind(s, &o.group, &o.version, &o.plural).is_ok_and(|i| i.builtin == Some(Builtin::Agent))
}

fn check_name(info: &KindInfo, name: &str) -> Result<(), ApiErr> {
    if info.builtin == Some(Builtin::Agent) {
        return AgentName::new(name)
            .map(|_| ())
            .map_err(|e| ApiErr::bad_request(e.to_string()));
    }
    if registry::is_dns_subdomain(name) {
        Ok(())
    } else {
        Err(ApiErr::bad_request(format!(
            "name {name:?} must be a lowercase DNS name"
        )))
    }
}

fn is_definition(s: &AppState, group: &str, plural: &str) -> bool {
    s.registry.lookup(group, plural).and_then(|k| k.builtin) == Some(Builtin::ResourceDefinition)
}

pub async fn put_one(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    body: Bytes,
) -> Result<Response, ApiErr> {
    let obj: Object =
        serde_json::from_slice(&body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))?;
    let expected_rv = parse_rv(obj.metadata.resource_version.as_deref())?;

    // Definition writes hold the lock exclusively from conflict check to registry update;
    // object writes hold it shared, so a kind cannot be redefined or deleted under them.
    let defs = s.defs.clone();
    let _guard = if is_definition(&s, &o.group, &o.plural) {
        crate::DefsGuard::Exclusive(defs.write_owned().await)
    } else {
        crate::DefsGuard::Shared(defs.read_owned().await)
    };

    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let api_version = format!("{}/{}", o.group, o.version);
    if obj.api_version != api_version || obj.kind != info.kind {
        return Err(ApiErr::bad_request(format!(
            "body is {} {}, path is {api_version} {}",
            obj.api_version, obj.kind, info.kind
        )));
    }
    if obj.metadata.name != o.name {
        return Err(ApiErr::bad_request(format!(
            "metadata.name {:?} does not match the path",
            obj.metadata.name
        )));
    }
    check_name(&info, &o.name)?;
    if obj.metadata.tenant.as_deref().is_some_and(|t| t != tenant) {
        return Err(ApiErr::forbidden(
            "tenant_mismatch",
            "metadata.tenant is set by the server from your identity",
        ));
    }

    let mut obj = obj;
    let mut old_spec = Value::Null;
    if matches!(
        info.builtin,
        Some(Builtin::Agent) | Some(Builtin::RegistryCredential)
    ) {
        let store = s.store.clone();
        let (info2, tenant2, name2) = (info.clone(), tenant.clone(), o.name.clone());
        let src = obj.spec["from"]["agent"].as_str().map(str::to_owned);
        let old = blocking(move || {
            let old = store.get(store_key(&info2, &tenant2, &name2))?;
            // A new fork may leave out the values it copies from its source, which reads hide.
            match (old, src) {
                (None, Some(src)) => Ok(store.get(store_key(&info2, &tenant2, &src))?),
                (old, _) => Ok(old),
            }
        })
        .await?;
        basera_api::secrets::keep_stored(&info.kind, &mut obj.spec, old.as_ref().map(|o| &o.spec))
            .map_err(|e| ApiErr::invalid(format!("invalid {}", info.kind), vec![e]))?;
        old_spec = old.map(|o| o.spec).unwrap_or_default();
    }
    if info.builtin == Some(Builtin::Agent) {
        check_env(&obj.spec)?;
        check_command(&obj.spec)?;
    }
    if info.builtin == Some(Builtin::AgentClass)
        && let Ok(c) = serde_json::from_value::<basera_api::AgentClassSpec>(obj.spec.clone())
        && let Some(why) = c.warm_from_error()
    {
        return Err(ApiErr::invalid(format!("spec.{why}"), vec![]));
    }
    if matches!(
        info.builtin,
        Some(Builtin::Agent) | Some(Builtin::AgentClass)
    ) && let Some(r) = obj.spec.get("recording").filter(|r| !r.is_null())
        && let Ok(r) = serde_json::from_value::<basera_api::recording::RecordingSpec>(r.clone())
        && let Some(why) = r.error()
    {
        return Err(ApiErr::invalid(format!("spec.{why}"), vec![]));
    }
    // In a cluster the router checks what callers write; what it replays to chunks is stored.
    if !p.cluster {
        match info.builtin {
            Some(Builtin::Agent) | Some(Builtin::AgentClass) => {
                check_net_hosts(&obj.spec["policy"])?;
                check_routes(&obj.spec)?;
            }
            Some(Builtin::Policy) => check_net_hosts(&obj.spec)?,
            _ => {}
        }
    }
    if matches!(
        info.builtin,
        Some(Builtin::Agent) | Some(Builtin::AgentClass)
    ) {
        check_accelerators(&obj.spec)?;
        check_display(&obj.spec)?;
    }

    let validator = info
        .versions
        .get(&o.version)
        .ok_or_else(|| ApiErr::internal("validator missing"))?;
    let errors: Vec<String> = validator
        .iter_errors(&obj.spec)
        .map(|e| format!("spec{}: {e}", e.instance_path()))
        .collect();
    if !errors.is_empty() {
        return Err(ApiErr::invalid(
            format!("{} spec does not match its schema", info.kind),
            errors,
        ));
    }

    if matches!(
        info.builtin,
        Some(Builtin::Agent) | Some(Builtin::AgentClass)
    ) && let Some(m) = &s.agents
    {
        m.admit_display(&tenant, &info.kind, &obj.spec).await?;
    }
    if info.builtin == Some(Builtin::Quota) && !p.platform_admin {
        return Err(ApiErr::forbidden(
            "forbidden",
            "quotas are set by a platform admin",
        ));
    }
    if info.builtin == Some(Builtin::Agent) {
        check_agent_quota(&s.store, &tenant, &o.name).await?;
        crate::ports::normalize_spec(&tenant, &o.name, &mut obj.spec)?;
        // The browser's DevTools drive it with the owner's rights: never from a public URL.
        if let Some(m) = &s.agents {
            let devtools = m.devtools_port();
            let public =
                obj.spec["ports"].as_array().into_iter().flatten().any(|p| {
                    p["port"].as_u64() == Some(u64::from(devtools)) && p["public"] == true
                });
            if public {
                return Err(ApiErr::invalid(
                    format!(
                        "spec.ports: {devtools} is where the browser's DevTools listen; it can't be public"
                    ),
                    vec![],
                ));
            }
        }
        if let Some(m) = &s.agents {
            m.admit_accelerators(&tenant, &o.name, &obj.spec).await?;
        }
    }
    // A fork's snapshot is fetched before the agent exists, so a missing one creates nothing.
    // A router places forks itself, so a chunk ignores `from`.
    // A fork of its class's warmFrom takes a warm slot restored from that snapshot, else is
    // forked from it here, on a cluster chunk too (the router gives it the download).
    let mut fork = None;
    let mut warm_fork = None;
    // The class of a new agent that could take a warm slot, so its pool counts the create.
    let mut warm_class = None;
    if info.builtin == Some(Builtin::Agent)
        && let Some(from) = obj.spec.get("from").filter(|f| !f.is_null())
    {
        let from: basera_api::ForkFrom = serde_json::from_value(from.clone())
            .map_err(|e| ApiErr::invalid(format!("spec.from: {e}"), vec![]))?;
        let (store, t, n, i) = (
            s.store.clone(),
            tenant.clone(),
            o.name.clone(),
            info.clone(),
        );
        let exists = blocking(move || Ok(store.get(store_key(&i, &t, &n))?.is_some())).await?;
        if !exists && let Some(mgr) = s.agents.clone() {
            let promised = mgr.promise_warm(&tenant, &obj.spec).await;
            warm_class = promised.as_ref().map(|w| w.class.clone());
            if let Some(uid) = promised.and_then(|w| w.uid) {
                warm_fork = Some((
                    uid,
                    format!("{}/{}", from.agent, from.snapshot.unwrap_or_default()),
                ));
            } else if let Some(src) = mgr.warm_fork(&tenant, &obj.spec).await? {
                fork = Some((mgr, src));
            } else if !p.cluster {
                let src = mgr.fetch_fork_source(&tenant, &o.name, &from).await?;
                fork = Some((mgr, src));
            }
        } else if !exists && !p.cluster {
            return Err(ApiErr::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "runtime_unavailable",
                "this daemon runs no sandboxes",
            ));
        }
    }

    let mut new_kind = None;
    let initial_status = match info.builtin {
        Some(Builtin::Agent) => json!({"phase": Phase::Created}),
        Some(Builtin::ResourceDefinition) => {
            let spec: ResourceDefinitionSpec = serde_json::from_value(obj.spec.clone())
                .map_err(|e| ApiErr::invalid(e.to_string(), vec![]))?;
            let compiled = registry::compile(&o.name, &spec)
                .map_err(|e| ApiErr::invalid("invalid definition", e))?;
            check_definition_update(&s.store, &tenant, &info, &o.name, &spec).await?;
            s.registry
                .check_conflict(&compiled)
                .map_err(|e| ApiErr::new(StatusCode::CONFLICT, "conflict", e))?;
            new_kind = Some(compiled);
            json!({})
        }
        _ => json!({}),
    };

    // A new agent of a class with a warm pool takes a booted slot's uid (RFC-0005).
    let warm = match (&s.agents, info.builtin, &fork, &warm_fork) {
        (_, _, _, Some((uid, _))) => Some(uid.clone()),
        (Some(m), Some(Builtin::Agent), None, None) => {
            let promised = m.promise_warm(&tenant, &obj.spec).await;
            warm_class = promised.as_ref().map(|w| w.class.clone());
            promised.and_then(|w| w.uid)
        }
        _ => None,
    };
    // A fork's row is created under its start gate, so nothing starts it before its snapshot.
    let mut reserved = match &fork {
        Some((mgr, _)) => Some(mgr.reserve_fork().await?),
        None => None,
    };
    let store = s.store.clone();
    let principal = p.name.clone();
    let info2 = info.clone();
    let (t2, n2) = (tenant.clone(), o.name.clone());
    let (t3, n3) = (tenant.clone(), o.name.clone());
    let warm_uid = warm
        .clone()
        .or_else(|| reserved.as_ref().map(|(u, _)| u.clone()));
    let applied = blocking(move || {
        Ok(store.apply(Apply {
            key: store_key(&info2, &tenant, &o.name),
            api_version: &api_version,
            spec: &obj.spec,
            labels: &obj.metadata.labels,
            initial_status,
            expected_rv,
            principal: &principal,
            uid: warm_uid.as_deref(),
        })?)
    })
    .await;
    // The slot goes back unless it became this agent.
    if let (Some(uid), Some(m)) = (&warm, &s.agents) {
        let became = matches!(&applied, Ok((o, Outcome::Created)) if o.metadata.uid.as_deref() == Some(uid.as_str()));
        if !became {
            m.unpromise_warm(uid);
        }
    }
    if let (Some(m), Some(class), Ok((_, Outcome::Created))) = (&s.agents, &warm_class, &applied) {
        m.warm_created(&t3, class, warm.is_some());
    }
    // So does the fork's reserved uid, unless it became this agent.
    if !matches!(&applied, Ok((_, Outcome::Created)))
        && let (Some((uid, held)), Some((mgr, _))) = (reserved.take(), &fork)
    {
        mgr.unreserve_fork(&uid, held);
    }
    let (mut saved, outcome) = applied?;
    if let Some(m) = &s.agents {
        match info.builtin {
            Some(Builtin::Agent) => m.recording_changed(saved.metadata.uid.as_deref()),
            Some(Builtin::AgentClass) => m.recording_changed(None),
            _ => {}
        }
    }
    if let Some(k) = new_kind {
        s.registry.register(k).map_err(ApiErr::internal)?;
    }
    if let Some((mgr, src)) = fork
        && outcome == Outcome::Created
        && let Some((_, held)) = reserved.take()
    {
        let uid = saved.metadata.uid.clone().unwrap_or_default();
        let store = s.store.clone();
        let info2 = info.clone();
        if let Err(e) = mgr.start_fork(&t2, &n2, &uid, src, &p.name, held).await {
            let principal = p.name.clone();
            let _ = blocking(move || {
                Ok(store.delete(store_key(&info2, &t2, &n2), None, &principal)?)
            })
            .await;
            return Err(e);
        }
        saved = blocking(move || Ok(store.get(store_key(&info2, &t2, &n2))?))
            .await?
            .unwrap_or(saved);
    }
    // An agent that took a slot restored from a snapshot records where its state came from.
    if let (Some((uid, from)), Some(m)) = (&warm_fork, &s.agents)
        && outcome == Outcome::Created
        && saved.metadata.uid.as_deref() == Some(uid.as_str())
    {
        m.note_warm_fork(&t3, &n3, from, &p.name).await;
    }
    if info.builtin == Some(Builtin::Agent) {
        journal_ports(&s, &p, &saved, &old_spec).await;
    }
    let code = if outcome == Outcome::Created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((code, Json(reveal(&p, saved))).into_response())
}

/// Journals the ports an agent write exposed or revoked. Exposure is configuration, so it is
/// kept whatever `journal_sync` says; a failure is logged, the write already stands.
async fn journal_ports(s: &AppState, p: &Principal, saved: &Object, old: &Value) {
    let changes = crate::ports::changes(old, &saved.spec);
    if changes.is_empty() {
        return;
    }
    let (store, principal) = (s.store.clone(), p.name.clone());
    let tenant = saved.metadata.tenant.clone().unwrap_or_default();
    let (name, uid) = (
        saved.metadata.name.clone(),
        saved.metadata.uid.clone().unwrap_or_default(),
    );
    let r = blocking(move || {
        let key = Key {
            tenant: &tenant,
            group: basera_api::GROUP,
            kind: crate::agents::AGENT,
            name: &name,
        };
        for (kind, payload) in &changes {
            store.append(basera_store::NewEvent {
                key,
                uid: &uid,
                event_type: kind,
                principal: &principal,
                payload,
            })?;
        }
        Ok(())
    })
    .await;
    if let Err(e) = r {
        tracing::warn!(error = %e.1.message, "could not journal a port change");
    }
}

/// A running agent's `status.resources`: what its sandbox has, and what waits for a restart;
/// and any agent's `status.ports`: its exposed ports with their slugs and URLs.
fn live_status(s: &AppState, mut o: Object) -> Object {
    if o.kind == crate::agents::AGENT
        && let (Some(m), Some(uid)) = (&s.agents, o.metadata.uid.as_deref())
        && let Some(r) = m.resource_status(uid, &o.spec)
        && let (Ok(v), Some(st)) = (serde_json::to_value(r), o.status.as_object_mut())
    {
        st.insert("resources".into(), v);
    }
    if o.kind == crate::agents::AGENT
        && let (Some(m), Some(uid)) = (&s.agents, o.metadata.uid.as_deref())
        && let Some(image) = m.image_status(uid)
        && let Some(st) = o.status.as_object_mut()
    {
        st.insert("image".into(), image.into());
    }
    if o.kind == crate::agents::AGENT
        && let (Some(m), Some(uid)) = (&s.agents, o.metadata.uid.as_deref())
        && let Some(held) = m.held_accelerators(uid)
        && let (Ok(v), Some(st)) = (serde_json::to_value(held), o.status.as_object_mut())
    {
        st.insert("accelerators".into(), v);
    }
    if o.kind == crate::agents::AGENT
        && let Some(m) = &s.agents
        && let Some(ports) = crate::ports::status(m, &o.spec)
        && let Some(st) = o.status.as_object_mut()
    {
        st.insert("ports".into(), ports);
    }
    o
}

/// The object as `p` may read it: secrets only for platform admins.
pub fn reveal(p: &Principal, mut o: Object) -> Object {
    if !p.platform_admin && o.api_version.starts_with("basera.dev/") {
        basera_api::secrets::redact_spec(&o.kind, &mut o.spec);
    }
    o
}

/// `resources.accelerators` names classes and asks for at least one device of each.
fn check_accelerators(spec: &Value) -> Result<(), ApiErr> {
    let Some(r) = spec
        .get("resources")
        .and_then(|r| serde_json::from_value::<basera_api::Resources>(r.clone()).ok())
    else {
        return Ok(());
    };
    let errors = r.accelerator_errors();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ApiErr::invalid("invalid accelerators", errors))
    }
}

/// `display` is a size a display can have.
fn check_display(spec: &Value) -> Result<(), ApiErr> {
    let Some(d) = spec
        .get("display")
        .filter(|d| !d.is_null())
        .and_then(|d| serde_json::from_value::<basera_api::display::DisplaySpec>(d.clone()).ok())
    else {
        return Ok(());
    };
    match d.error() {
        Some(why) => Err(ApiErr::invalid("invalid display", vec![why])),
        None => Ok(()),
    }
}

/// Environment names must be usable and appear once.
fn check_env(spec: &Value) -> Result<(), ApiErr> {
    let Some(env) = spec.get("env").and_then(Value::as_array) else {
        return Ok(());
    };
    let mut seen = std::collections::HashSet::new();
    let mut errors = Vec::new();
    for e in env {
        let name = e.get("name").and_then(Value::as_str).unwrap_or_default();
        if !basera_api::secrets::valid_env_name(name) {
            errors.push(format!("env {name:?} is not a valid variable name"));
        } else if !seen.insert(name) {
            errors.push(format!("env {name} is set twice"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ApiErr::invalid("invalid env", errors))
    }
}

fn check_routes(spec: &Value) -> Result<(), ApiErr> {
    let errors = basera_policy::bad_routes(&spec["egressRoutes"]);
    match errors.is_empty() {
        true => Ok(()),
        false => Err(ApiErr::invalid("invalid egressRoutes", errors)),
    }
}

/// Every `net` grant's host in `policy` is a name, an address or a valid network.
fn check_net_hosts(policy: &Value) -> Result<(), ApiErr> {
    let errors = basera_policy::bad_hosts(policy);
    match errors.is_empty() {
        true => Ok(()),
        false => Err(ApiErr::invalid("invalid policy", errors)),
    }
}

/// `command` names a program and, with the agent's env, fits the one message a sandbox reads a
/// command from.
fn check_command(spec: &Value) -> Result<(), ApiErr> {
    let Some(command) = spec
        .get("command")
        .and_then(Value::as_array)
        .filter(|c| !c.is_empty())
    else {
        return Ok(());
    };
    if command.first().is_some_and(|p| p.as_str() == Some("")) {
        return Err(ApiErr::invalid(
            "invalid command",
            vec!["command[0] must name a program".into()],
        ));
    }
    let env: usize = spec
        .get("env")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|e| {
            let len = |k| e.get(k).and_then(Value::as_str).map_or(0, str::len);
            len("name") + 1 + len("value")
        })
        .sum();
    let size = env
        + command
            .iter()
            .filter_map(Value::as_str)
            .map(str::len)
            .sum::<usize>();
    if size > basera_platform::MAX_COMMAND {
        return Err(ApiErr::invalid(
            "invalid command",
            vec![format!(
                "command and env are {size} bytes; at most {} are taken",
                basera_platform::MAX_COMMAND
            )],
        ));
    }
    Ok(())
}

/// `group` and `plural` are pinned by the name; `kind` and `scope` key stored objects, so
/// changing either would orphan every existing object of the kind.
async fn check_definition_update(
    store: &Arc<Store>,
    tenant: &str,
    info: &KindInfo,
    name: &str,
    spec: &ResourceDefinitionSpec,
) -> Result<(), ApiErr> {
    let (store, tenant, group, kind, name) = (
        store.clone(),
        tenant.to_owned(),
        info.group.clone(),
        info.kind.clone(),
        name.to_owned(),
    );
    let current = blocking(move || {
        Ok(store.get(Key {
            tenant: &tenant,
            group: &group,
            kind: &kind,
            name: &name,
        })?)
    })
    .await?;
    let Some(current) = current else {
        return Ok(());
    };
    let old: ResourceDefinitionSpec =
        serde_json::from_value(current.spec).map_err(ApiErr::internal)?;
    let mut errs = vec![];
    if old.kind != spec.kind {
        errs.push(format!(
            "kind cannot change ({} -> {})",
            old.kind, spec.kind
        ));
    }
    if old.scope != spec.scope {
        errs.push(format!(
            "scope cannot change ({:?} -> {:?})",
            old.scope, spec.scope
        ));
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(ApiErr::invalid("immutable fields changed", errs))
    }
}

#[derive(Debug, Deserialize)]
pub struct StatusBody {
    status: Value,
    #[serde(default)]
    metadata: Option<StatusMeta>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusMeta {
    resource_version: Option<String>,
}

pub async fn put_status(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    body: Bytes,
) -> Result<Json<Object>, ApiErr> {
    // Controllers act on status fields such as the worker and snapshot, so tenants must not
    // be able to set them.
    if !p.platform_admin {
        return Err(ApiErr::forbidden(
            "forbidden",
            "status is written by controllers",
        ));
    }
    let _shared = s.defs.read().await;
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let b: StatusBody =
        serde_json::from_slice(&body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))?;
    if !b.status.is_object() {
        return Err(ApiErr::bad_request("status must be an object"));
    }
    let expected_rv = parse_rv(b.metadata.and_then(|m| m.resource_version).as_deref())?;
    let is_agent = info.builtin == Some(Builtin::Agent);
    if is_agent {
        serde_json::from_value::<AgentStatus>(b.status.clone())
            .map_err(|e| ApiErr::invalid("invalid Agent status", vec![e.to_string()]))?;
    }
    let store = s.store.clone();
    let principal = p.name.clone();
    let (obj, _) = blocking(move || {
        Ok(store.update_status(
            store_key(&info, &tenant, &o.name),
            b.status,
            expected_rv,
            &principal,
            |old, new| {
                if is_agent {
                    check_phase(old, new)
                } else {
                    Ok(())
                }
            },
        )?)
    })
    .await?;
    Ok(Json(obj))
}

pub fn check_phase(old: &Value, new: &Value) -> Result<(), String> {
    let from: Phase = serde_json::from_value(old["phase"].clone()).map_err(|e| e.to_string())?;
    let to: Phase = serde_json::from_value(new["phase"].clone()).map_err(|e| e.to_string())?;
    if from.can_transition_to(to) {
        Ok(())
    } else {
        Err(format!(
            "{from:?} -> {to:?} is not a legal agent transition"
        ))
    }
}

pub async fn delete_one(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Query(q): Query<DeleteQuery>,
) -> Result<Json<Object>, ApiErr> {
    let defs = s.defs.clone();
    let _guard = if is_definition(&s, &o.group, &o.plural) {
        crate::DefsGuard::Exclusive(defs.write_owned().await)
    } else {
        crate::DefsGuard::Shared(defs.read_owned().await)
    };
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let store = s.store.clone();
    let principal = p.name.clone();
    let info2 = info.clone();
    // With the definitions lock held exclusively no object write of the kind can be in
    // flight, so counting and then deleting cannot race.
    let deleted = blocking(move || {
        let key = store_key(&info2, &tenant, &o.name);
        if info2.builtin == Some(Builtin::ResourceDefinition) {
            let obj = store
                .get(key)?
                .ok_or_else(|| ApiErr::not_found(format!("{} not found", o.name)))?;
            let spec: ResourceDefinitionSpec =
                serde_json::from_value(obj.spec).map_err(ApiErr::internal)?;
            let n = store.count_kind(&spec.group, &spec.kind)?;
            if n > 0 {
                return Err(ApiErr::new(
                    StatusCode::CONFLICT,
                    "in_use",
                    format!("{n} {} objects still exist; delete them first", spec.kind),
                ));
            }
        }
        Ok(store.delete(key, q.resource_version, &principal)?)
    })
    .await?;
    if info.builtin == Some(Builtin::ResourceDefinition) {
        let spec: ResourceDefinitionSpec =
            serde_json::from_value(deleted.spec.clone()).map_err(ApiErr::internal)?;
        s.registry
            .unregister(&spec.group, &spec.plural)
            .map_err(ApiErr::internal)?;
    }
    Ok(Json(deleted))
}

async fn events_inner(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Query(q): Query<EventsQuery>,
) -> Result<Response, ApiErr> {
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let limit = page_size(q.limit)?;
    let uid = journal_uid(&s, &info, &tenant, &o.name, q.uid.clone()).await?;
    if q.watch {
        return Ok(watch::object(s, uid, q.since).await);
    }
    let store = s.store.clone();
    let mut evs = blocking(move || Ok(store.events_for_uid(&uid, q.since, limit + 1)?)).await?;
    let more = evs.len() as i64 > limit;
    evs.truncate(limit as usize);
    let next = evs.last().map(|e| e.object_seq);
    let items: Vec<_> = evs.into_iter().map(watch::journal_event).collect();
    let mut body = json!({"items": items});
    if more && let Some(n) = next {
        body["continue"] = json!(n.to_string());
    }
    Ok(Json(body).into_response())
}

/// The uid whose journal a call on object `name` reads: the object's, or `wanted` for a deleted
/// one, which must have been this tenant's object of this kind and name.
pub(crate) async fn journal_uid(
    s: &AppState,
    info: &Arc<KindInfo>,
    tenant: &str,
    name: &str,
    wanted: Option<String>,
) -> Result<String, ApiErr> {
    let store = s.store.clone();
    let (info2, tenant, name) = (info.clone(), tenant.to_owned(), name.to_owned());
    blocking(move || -> Result<String, ApiErr> {
        let Some(uid) = wanted else {
            return store
                .get(store_key(&info2, &tenant, &name))?
                .and_then(|obj| obj.metadata.uid)
                .ok_or_else(|| {
                    ApiErr::not_found(format!("{name} not found; pass ?uid= for a deleted object"))
                });
        };
        // A uid must still belong to this tenant, kind and name: check it in the journal.
        let first = store.events_for_uid(&uid, 0, 1)?;
        match first.first() {
            Some(e)
                if e.tenant == tenant
                    && e.kind == info2.kind
                    && e.group == info2.group
                    && e.name == name =>
            {
                Ok(uid)
            }
            _ => Err(ApiErr::not_found(format!("no journal for uid {uid}"))),
        }
    })
    .await
}

#[derive(Debug, Deserialize)]
pub struct ToolPath {
    group: String,
    version: String,
    plural: String,
    name: String,
    tool: String,
}

#[derive(Debug, Default, Deserialize)]
pub struct ToolQuery {
    #[serde(default)]
    stream: bool,
}

pub(crate) fn agents_of(
    s: &AppState,
    group: &str,
    version: &str,
    plural: &str,
) -> Result<Arc<crate::agents::AgentManager>, ApiErr> {
    let info = kind(s, group, version, plural)?;
    if info.builtin != Some(Builtin::Agent) {
        return Err(ApiErr::not_found(format!("{plural} have no tools")));
    }
    s.agents.clone().ok_or_else(|| {
        ApiErr::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime_unavailable",
            "this daemon runs no sandboxes",
        )
    })
}

/// The tools this agent's runtime supports, with their input schemas.
async fn list_tools_inner(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
) -> Result<Json<Value>, ApiErr> {
    let mgr = agents_of(&s, &o.group, &o.version, &o.plural)?;
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let store = s.store.clone();
    let (t2, n2) = (tenant.clone(), o.name.clone());
    let agent = blocking(move || Ok(store.get(store_key(&info, &t2, &n2))?))
        .await?
        .ok_or_else(|| ApiErr::not_found(format!("agent {} not found", o.name)))?;
    let (runtime, class, _) = mgr.runtime_for(&tenant, &agent).await?;
    let caps = runtime.capabilities();
    // The display tools only for an agent that has one.
    let display = serde_json::from_value::<basera_api::AgentSpec>(agent.spec.clone())
        .is_ok_and(|a| a.display(&class).is_some());
    let tools: Vec<_> = basera_api::tools::catalog()
        .into_iter()
        .filter(|t| crate::agents::tools::supported(&caps, t.needs))
        .filter(|t| display || t.needs != basera_api::tools::Needs::Display)
        // In a cluster the router answers the snapshot tools, with its store.
        .filter(|t| {
            t.needs != basera_api::tools::Needs::Snapshots || p.cluster || mgr.has_snapshot_store()
        })
        .collect();
    Ok(Json(json!({"tools": tools, "runtime": caps})))
}

async fn call_tool_inner(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(t): Path<ToolPath>,
    Query(q): Query<ToolQuery>,
    body: Bytes,
) -> Result<Response, ApiErr> {
    let mgr = agents_of(&s, &t.group, &t.version, &t.plural)?;
    let info = kind(&s, &t.group, &t.version, &t.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let input: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))?
    };
    if q.stream && t.tool == "exec" {
        return Ok(crate::watch::exec_stream(
            mgr, tenant, t.name, p.name, input,
        ));
    }
    let out = crate::agents::tools::call(&mgr, &tenant, &t.name, &p.name, &t.tool, input).await?;
    Ok(Json(out).into_response())
}

/// A tenant's `default` Quota, if it has one.
pub async fn quota(
    store: &Arc<Store>,
    tenant: &str,
) -> Result<Option<basera_api::QuotaSpec>, ApiErr> {
    let (store, t) = (store.clone(), tenant.to_owned());
    let q = blocking(move || {
        Ok(store.get(basera_store::Key {
            tenant: &t,
            group: basera_api::GROUP,
            kind: "Quota",
            name: "default",
        })?)
    })
    .await?;
    q.map(|o| serde_json::from_value(o.spec).map_err(ApiErr::internal))
        .transpose()
}

/// Refuses a new agent past the tenant's `maxAgents`. Updates to existing agents always pass.
async fn check_agent_quota(store: &Arc<Store>, tenant: &str, name: &str) -> Result<(), ApiErr> {
    let Some(max) = quota(store, tenant).await?.and_then(|q| q.max_agents) else {
        return Ok(());
    };
    let (st, t, n) = (store.clone(), tenant.to_owned(), name.to_owned());
    let (exists, count) = blocking(move || {
        let exists = st
            .get(basera_store::Key {
                tenant: &t,
                group: basera_api::GROUP,
                kind: "Agent",
                name: &n,
            })?
            .is_some();
        let (all, _) = st.list_all(&t, basera_api::GROUP, "Agent")?;
        Ok((exists, all.len()))
    })
    .await?;
    if !exists && count >= max as usize {
        return Err(ApiErr::new(
            StatusCode::TOO_MANY_REQUESTS,
            "quota_exceeded",
            format!("tenant {tenant} already has {count} agents; its quota allows {max}"),
        ));
    }
    Ok(())
}

/// For a router-named caller: 421 when this chunk holds no such agent, so the router re-resolves.
/// Every other error, a missing file or tool included, passes through unchanged.
pub(crate) async fn held_here(
    s: &AppState,
    p: &Principal,
    group: &str,
    version: &str,
    plural: &str,
    name: &str,
) -> Result<(), ApiErr> {
    if !p.cluster {
        return Ok(());
    }
    let info = kind(s, group, version, plural)?;
    if info.builtin != Some(Builtin::Agent) {
        return Ok(());
    }
    let tenant = tenant_for(p, &info)?;
    let store = s.store.clone();
    let name2 = name.to_owned();
    let found = blocking(move || Ok(store.get(store_key(&info, &tenant, &name2))?)).await?;
    match found {
        Some(_) => Ok(()),
        None => Err(not_here(
            p,
            true,
            ApiErr::not_found(format!("agent {name} not found")),
        )),
    }
}

/// (tenant, agent, uid, epoch) of a router's call that names which agent it means, except the
/// router's own writes of the agent, which carry its new placement in the body.
fn asked_for(
    req: &axum::extract::Request,
) -> Option<(String, String, Option<String>, Option<String>)> {
    let named = |h: &str| {
        req.headers()
            .get(h)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let (uid, epoch) = (
        named(basera_core::cluster::AGENT_UID),
        named(basera_core::cluster::AGENT_EPOCH),
    );
    if uid.is_none() && epoch.is_none() {
        return None;
    }
    let tenant = req
        .extensions()
        .get::<Principal>()
        .filter(|p| p.cluster)?
        .tenant
        .clone()?;
    // The cluster's own calls (snapshots, rollback) as well as the API's.
    let path = req.uri().path();
    let rest = path
        .strip_prefix("/apis/basera.dev/v1alpha1/agents/")
        .or_else(|| path.strip_prefix("/cluster/v1/agents/"))?;
    let (name, sub) = rest.split_once('/').unwrap_or((rest, ""));
    if sub.is_empty() && req.method() != "GET" {
        return None;
    }
    Some((tenant.as_str().to_owned(), name.to_owned(), uid, epoch))
}

/// For a router's call naming the agent's cluster uid and epoch: 421 when the copy here is
/// another one (it moved since, or was deleted and recreated), so the router re-resolves instead
/// of reaching a stale copy. A router that names neither keeps the old behaviour.
pub async fn same_agent(
    State(s): State<AppState>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    use basera_core::cluster::{EPOCH_LABEL, UID_LABEL};
    let Some((tenant, name, uid, epoch)) = asked_for(&req) else {
        return next.run(req).await;
    };
    let store = s.store.clone();
    let found = blocking(move || {
        Ok(store.get(Key {
            tenant: &tenant,
            group: basera_api::GROUP,
            kind: crate::agents::AGENT,
            name: &name,
        })?)
    })
    .await;
    let Ok(Some(obj)) = found else {
        return next.run(req).await;
    };
    let l = &obj.metadata.labels;
    let differs = |label: &str, want: &Option<String>| matches!((l.get(label), want), (Some(have), Some(want)) if have != want);
    if differs(UID_LABEL, &uid) || differs(EPOCH_LABEL, &epoch) {
        return ApiErr::new(
            StatusCode::MISDIRECTED_REQUEST,
            "agent_not_here",
            format!(
                "the agent {} here is not the one the cluster places",
                obj.metadata.name
            ),
        )
        .into_response();
    }
    next.run(req).await
}

pub async fn events(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    q: Query<EventsQuery>,
) -> Result<Response, ApiErr> {
    held_here(&s, &p, &o.group, &o.version, &o.plural, &o.name).await?;
    events_inner(State(s), Extension(p), Path(o), q).await
}

/// `GET .../agents/{name}/stats`: activity and usage, without starting the agent.
pub async fn stats(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
) -> Result<Response, ApiErr> {
    held_here(&s, &p, &o.group, &o.version, &o.plural, &o.name).await?;
    let mgr = agents_of(&s, &o.group, &o.version, &o.plural)?;
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    Ok(Json(mgr.stats(&tenant, &o.name).await?).into_response())
}

pub async fn list_tools(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
) -> Result<Json<Value>, ApiErr> {
    held_here(&s, &p, &o.group, &o.version, &o.plural, &o.name).await?;
    list_tools_inner(State(s), Extension(p), Path(o)).await
}

pub async fn call_tool(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(t): Path<ToolPath>,
    q: Query<ToolQuery>,
    body: Bytes,
) -> Result<Response, ApiErr> {
    held_here(&s, &p, &t.group, &t.version, &t.plural, &t.name).await?;
    call_tool_inner(State(s), Extension(p), Path(t), q, body).await
}

/// `POST /snapshots/restore`: recreate agents a lost database forgot, from their snapshots'
/// records (platform admins).
pub async fn restore_snapshots(
    State(s): State<AppState>,
    axum::Extension(p): axum::Extension<Principal>,
    Json(req): Json<crate::agents::RestoreRequest>,
) -> Result<Json<crate::agents::RestoreReport>, ApiErr> {
    if !p.platform_admin {
        return Err(ApiErr::forbidden(
            "forbidden",
            "restoring agents needs a platform admin",
        ));
    }
    let mgr = s.agents.clone().ok_or_else(|| {
        ApiErr::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "runtime_unavailable",
            "this daemon runs no sandboxes",
        )
    })?;
    let caller = p.tenant.as_ref().map(|t| t.as_str().to_owned());
    mgr.restore_from_snapshots(req, caller.as_deref(), &p.name)
        .await
        .map(Json)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotBody {
    name: String,
    /// `false` keeps the agent's files only, never its memory.
    #[serde(default = "with_memory")]
    memory: bool,
}

fn with_memory() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollbackBody {
    snapshot: String,
}

// ---- exec, attach and file transfer (see crate::streams) ----

#[derive(Debug, Deserialize)]
pub struct AgentPath {
    pub(crate) group: String,
    pub(crate) version: String,
    pub(crate) plural: String,
    pub(crate) name: String,
}

/// Resolves a stream call's agent the way tool calls do.
pub(crate) async fn stream_target(
    s: &AppState,
    p: &Principal,
    o: &AgentPath,
) -> Result<crate::streams::Target, ApiErr> {
    held_here(s, p, &o.group, &o.version, &o.plural, &o.name).await?;
    let mgr = agents_of(s, &o.group, &o.version, &o.plural)?;
    let info = kind(s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(p, &info)?;
    Ok(crate::streams::Target {
        mgr,
        tenant,
        agent: o.name.clone(),
        principal: p.name.clone(),
    })
}

pub async fn stream_interpreter(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    body: Bytes,
) -> Result<Response, ApiErr> {
    crate::streams::interpreter(stream_target(&s, &p, &o).await?, body).await
}

#[derive(Debug, Deserialize)]
pub struct ContextPath {
    group: String,
    version: String,
    plural: String,
    name: String,
    context: String,
}

impl ContextPath {
    fn agent(&self) -> AgentPath {
        AgentPath {
            group: self.group.clone(),
            version: self.version.clone(),
            plural: self.plural.clone(),
            name: self.name.clone(),
        }
    }
}

/// `GET .../interpreters`: the agent's interpreter contexts.
pub async fn interpreters_list(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
) -> Result<Json<Value>, ApiErr> {
    let t = stream_target(&s, &p, &o).await?;
    crate::agents::interpreters::list(&t.mgr, &t.tenant, &t.agent)
        .await
        .map(Json)
}

/// `POST .../interpreters`: a context with its own working directory.
pub async fn interpreter_create(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    Json(b): Json<crate::agents::interpreters::CreateBody>,
) -> Result<Response, ApiErr> {
    let t = stream_target(&s, &p, &o).await?;
    let v =
        crate::agents::interpreters::create(&t.mgr, &t.tenant, &t.agent, &t.principal, b).await?;
    Ok((StatusCode::CREATED, Json(v)).into_response())
}

/// `POST .../interpreters/{context}/restart`: a fresh interpreter, its state gone.
// Reads its body though unused: closing on an unread body resets the reply in flight.
pub async fn interpreter_restart(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ContextPath>,
    _body: axum::body::Bytes,
) -> Result<Json<Value>, ApiErr> {
    let t = stream_target(&s, &p, &o.agent()).await?;
    crate::agents::interpreters::stop(&t.mgr, &t.tenant, &t.agent, &t.principal, &o.context, true)
        .await
        .map(Json)
}

/// `DELETE .../interpreters/{context}`; the default context is restarted instead.
pub async fn interpreter_delete(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ContextPath>,
) -> Result<Json<Value>, ApiErr> {
    let t = stream_target(&s, &p, &o.agent()).await?;
    crate::agents::interpreters::stop(&t.mgr, &t.tenant, &t.agent, &t.principal, &o.context, false)
        .await
        .map(Json)
}

pub async fn stream_exec(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    body: Bytes,
) -> Result<Response, ApiErr> {
    crate::streams::exec(stream_target(&s, &p, &o).await?, body).await
}

pub async fn stream_logs(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    body: Bytes,
) -> Result<Response, ApiErr> {
    crate::streams::process_logs(stream_target(&s, &p, &o).await?, body).await
}

pub async fn stream_raw_head(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    Query(q): Query<crate::streams::RawQuery>,
) -> Result<Response, ApiErr> {
    crate::streams::raw_head(stream_target(&s, &p, &o).await?, q).await
}

pub async fn stream_raw_read(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    Query(q): Query<crate::streams::RawQuery>,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiErr> {
    crate::streams::raw_read(stream_target(&s, &p, &o).await?, q, &headers).await
}

pub async fn stream_raw_write(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    Query(q): Query<crate::streams::RawQuery>,
    headers: axum::http::HeaderMap,
    body: axum::body::Body,
) -> Result<Response, ApiErr> {
    crate::streams::raw_write(stream_target(&s, &p, &o).await?, q, &headers, body).await
}

pub async fn stream_watch(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    body: Bytes,
) -> Result<Response, ApiErr> {
    crate::streams::watch(stream_target(&s, &p, &o).await?, body).await
}

pub async fn stream_attach(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    query: axum::extract::RawQuery,
    ws: axum::extract::ws::WebSocketUpgrade,
) -> Result<Response, ApiErr> {
    let q = crate::streams::attach_query(query.0.as_deref())?;
    crate::streams::attach(stream_target(&s, &p, &o).await?, q, ws).await
}

/// `GET .../display`: whether the agent has a display, and whether it is up.
pub async fn display_status(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
) -> Result<Json<Value>, ApiErr> {
    let t = stream_target(&s, &p, &o).await?;
    crate::agents::display::status(&t.mgr, &t.tenant, &t.agent)
        .await
        .map(Json)
}

/// `GET .../display/screenshot`: the image itself. Its `ETag` is the screen's token: a
/// request with `If-None-Match` (or `if_changed_since`) for a screen that hasn't changed is
/// answered `304`.
pub async fn display_screenshot(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    headers: axum::http::HeaderMap,
    query: axum::extract::RawQuery,
) -> Result<Response, ApiErr> {
    use crate::agents::display::Shot;
    use axum::http::{HeaderValue, header};
    let mut q = crate::agents::display::screenshot_query(query.0.as_deref())?;
    if q.if_changed_since.is_none() {
        q.if_changed_since = headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .map(|v| {
                v.trim()
                    .trim_start_matches("W/")
                    .trim_matches('"')
                    .to_owned()
            })
            .filter(|v| !v.is_empty());
    }
    let t = stream_target(&s, &p, &o).await?;
    let etag = |t: &str| HeaderValue::from_str(&format!("\"{t}\"")).ok();
    match crate::agents::display::screenshot(&t.mgr, &t.tenant, &t.agent, &q).await? {
        Shot::Unchanged(token) => {
            let mut r = axum::http::StatusCode::NOT_MODIFIED.into_response();
            if let Some(v) = etag(&token) {
                r.headers_mut().insert(header::ETAG, v);
            }
            Ok(r)
        }
        Shot::Image(image, bytes) => {
            let mut r = (
                [
                    (header::CONTENT_TYPE, image.format.content_type()),
                    (header::CACHE_CONTROL, "no-store"),
                ],
                bytes,
            )
                .into_response();
            let h = r.headers_mut();
            if let Some(v) = image.token.as_deref().and_then(etag) {
                h.insert(header::ETAG, v);
            }
            if let Some(f) = image.scale
                && let Ok(v) = HeaderValue::from_str(&format!("{f}"))
            {
                h.insert("basera-display-scale", v);
            }
            if let Some(c) = image.changed
                && let Ok(v) =
                    HeaderValue::from_str(&format!("{},{},{},{}", c.x, c.y, c.width, c.height))
            {
                h.insert("basera-display-changed", v);
            }
            if let Some(c) = image.region
                && let Ok(v) =
                    HeaderValue::from_str(&format!("{},{},{},{}", c.x, c.y, c.width, c.height))
            {
                h.insert("basera-display-region", v);
            }
            Ok(r)
        }
    }
}

/// `GET .../display/windows`: the top-level windows, top of the stack first.
pub async fn display_windows(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
) -> Result<Json<Value>, ApiErr> {
    let t = stream_target(&s, &p, &o).await?;
    let w = crate::agents::display::windows(&t.mgr, &t.tenant, &t.agent).await?;
    Ok(Json(serde_json::json!({"windows": w})))
}

/// `GET .../display/a11y`: the accessibility nodes matching `role`, `name`, `interactive`,
/// `visible` and `max`.
pub async fn display_a11y(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    query: axum::extract::RawQuery,
) -> Result<Json<basera_api::display::A11yTree>, ApiErr> {
    let q = crate::agents::display::a11y_query(query.0.as_deref())?;
    let t = stream_target(&s, &p, &o).await?;
    crate::agents::display::a11y(&t.mgr, &t.tenant, &t.agent, q)
        .await
        .map(Json)
}

/// `GET .../display/text`: the words OCR reads on the screen, or where `find` is.
pub async fn display_text(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    query: axum::extract::RawQuery,
) -> Result<Json<basera_api::display::OcrResult>, ApiErr> {
    let (region, find) = crate::agents::display::text_query(query.0.as_deref())?;
    let t = stream_target(&s, &p, &o).await?;
    crate::agents::display::text(&t.mgr, &t.tenant, &t.agent, region, find)
        .await
        .map(Json)
}

/// `GET .../display/marks`: a screenshot with numbered boxes, and the boxes, as JSON.
pub async fn display_marks(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    query: axum::extract::RawQuery,
) -> Result<Json<basera_api::display::Image>, ApiErr> {
    let (from, q) = crate::agents::display::marks_query(query.0.as_deref())?;
    let t = stream_target(&s, &p, &o).await?;
    crate::agents::display::marks(&t.mgr, &t.tenant, &t.agent, from, &q)
        .await
        .map(Json)
}

/// `POST .../display/actions`: `{"actions": [...]}`, run in order.
pub async fn display_actions(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    body: Bytes,
) -> Result<Json<basera_api::display::ActResult>, ApiErr> {
    let t = stream_target(&s, &p, &o).await?;
    let (actions, opts) = crate::agents::display::parse_actions(&body)?;
    crate::agents::display::act(&t.mgr, &t.tenant, &t.agent, &t.principal, actions, &opts)
        .await
        .map(Json)
}

#[derive(Debug, Deserialize)]
pub struct WaitQuery {
    #[serde(default = "default_wait_s")]
    timeout_s: u64,
}

fn default_wait_s() -> u64 {
    basera_api::display::MAX_CONTROL_WAIT_S
}

/// `GET .../display/control/wait?timeout_s=N`: the control once the agent holds its display
/// again, or at `N` seconds (up to 300).
pub async fn wait_display_control(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    Query(q): Query<WaitQuery>,
) -> Result<Json<basera_api::display::Control>, ApiErr> {
    let t = stream_target(&s, &p, &o).await?;
    crate::agents::display::wait_control(&t.mgr, &t.tenant, &t.agent, q.timeout_s)
        .await
        .map(Json)
}

/// `GET .../display/control`: who may give the display input.
pub async fn display_control(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
) -> Result<Json<basera_api::display::Control>, ApiErr> {
    let t = stream_target(&s, &p, &o).await?;
    crate::agents::display::control(&t.mgr, &t.tenant, &t.agent)
        .await
        .map(Json)
}

/// `POST .../display/control`: `{"holder": "shared"|"agent"|"human", "message"?, "timeout_s"?}`.
pub async fn set_display_control(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    body: Bytes,
) -> Result<Json<basera_api::display::Control>, ApiErr> {
    let t = stream_target(&s, &p, &o).await?;
    let req: basera_api::display::ControlRequest =
        serde_json::from_slice(&body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))?;
    crate::agents::display::set_control(&t.mgr, &t.tenant, &t.agent, &t.principal, req)
        .await
        .map(Json)
}

/// `GET .../display/vnc`: the display's RFB over a WebSocket, for a live view.
pub async fn display_vnc(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
    ws: axum::extract::ws::WebSocketUpgrade,
) -> Result<Response, ApiErr> {
    crate::streams::display_view(stream_target(&s, &p, &o).await?, ws).await
}

/// Resolves a port call's agent the way tool calls do.
async fn port_target(
    s: &AppState,
    p: &Principal,
    o: &PortPath,
) -> Result<crate::streams::Target, ApiErr> {
    let path = AgentPath {
        group: o.group.clone(),
        version: o.version.clone(),
        plural: o.plural.clone(),
        name: o.name.clone(),
    };
    stream_target(s, p, &path).await
}

#[derive(Debug, Deserialize)]
pub struct PortPath {
    group: String,
    version: String,
    plural: String,
    name: String,
    port: u16,
}

/// `GET .../ports/{port}/connect`: a TCP tunnel to the port over a WebSocket.
pub async fn port_connect(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<PortPath>,
    ws: axum::extract::ws::WebSocketUpgrade,
) -> Result<Response, ApiErr> {
    let t = port_target(&s, &p, &o).await?;
    crate::streams::tunnel(t, o.port, ws).await
}

pub async fn ports_list(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<AgentPath>,
) -> Result<Response, ApiErr> {
    crate::ports::list(stream_target(&s, &p, &o).await?).await
}

/// `.../ports/{port}/proxy/...`: the rest of the path, as sent, goes to the agent's server.
pub async fn port_proxy(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<PortPath>,
    req: axum::extract::Request,
) -> Result<Response, ApiErr> {
    let t = port_target(&s, &p, &o).await?;
    let pq = crate::ports::rest_of(&req, 8);
    crate::ports::proxy(t, o.port, req, &pq).await
}

#[derive(Debug, Deserialize)]
pub struct SnapshotPath {
    group: String,
    version: String,
    plural: String,
    name: String,
    snapshot: String,
}

/// The agent manager and tenant for a snapshot call on agent `o`.
fn snapshot_call(
    s: &AppState,
    p: &Principal,
    group: &str,
    version: &str,
    plural: &str,
) -> Result<(Arc<crate::agents::AgentManager>, String), ApiErr> {
    let mgr = agents_of(s, group, version, plural)?;
    let info = kind(s, group, version, plural)?;
    Ok((mgr, tenant_for(p, &info)?))
}

/// `POST agents/{name}/snapshots`: save the agent under a name.
pub async fn create_snapshot(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Json(b): Json<SnapshotBody>,
) -> Result<Response, ApiErr> {
    let (mgr, tenant) = snapshot_call(&s, &p, &o.group, &o.version, &o.plural)?;
    let info = mgr
        .create_snapshot(&tenant, &o.name, &b.name, b.memory)
        .await?;
    Ok((StatusCode::CREATED, Json(info)).into_response())
}

/// `POST agents/{name}/forks`: `count` copies of the agent from one snapshot, made by the
/// same path as one fork each. Answers each copy's outcome: one that fails leaves the others.
pub async fn forks(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Json(b): Json<basera_api::ForksRequest>,
) -> Result<Response, ApiErr> {
    let (mgr, tenant) = snapshot_call(&s, &p, &o.group, &o.version, &o.plural)?;
    let names = b.names(&o.name).map_err(|e| ApiErr::invalid(e, vec![]))?;
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let store = s.store.clone();
    let (i2, t2, n2) = (info.clone(), tenant.clone(), names.clone());
    let src = o.name.clone();
    let (source, taken) = blocking(move || {
        let source = store.get(store_key(&i2, &t2, &src))?;
        let mut taken = Vec::new();
        for n in &n2 {
            if store.get(store_key(&i2, &t2, n))?.is_some() {
                taken.push(n.clone());
            }
        }
        Ok((source, taken))
    })
    .await?;
    let source = source.ok_or_else(|| ApiErr::not_found(format!("agent {} not found", o.name)))?;
    // A PUT of an existing name would change that agent: none is touched.
    if !taken.is_empty() {
        return Err(ApiErr::new(
            StatusCode::CONFLICT,
            "already_exists",
            format!("agents already exist: {}", taken.join(", ")),
        ));
    }
    let own = b.snapshot.is_none();
    let snapshot = match b.snapshot.clone() {
        Some(n) => n,
        None => {
            let n = format!("forks-{}", chrono::Utc::now().format("%Y%m%d%H%M%S%3f"));
            mgr.create_snapshot(&tenant, &o.name, &n, true).await?;
            n
        }
    };
    let mut spec = basera_api::fork_spec(&source.spec, &o.name, Some(&snapshot));
    if b.running {
        spec["state"] = json!("Running");
    }
    let copies = names.iter().map(|n| {
        let body = json!({
            "apiVersion": basera_api::core_api_version(),
            "kind": "Agent",
            "metadata": {"name": n},
            "spec": spec,
        });
        put_one(
            State(s.clone()),
            Extension(p.clone()),
            Path(ObjectPath {
                group: o.group.clone(),
                version: o.version.clone(),
                plural: o.plural.clone(),
                name: n.clone(),
            }),
            Bytes::from(body.to_string()),
        )
    });
    let made = futures_util::future::join_all(copies).await;
    if own
        && let Err(e) = mgr
            .delete_snapshot(&tenant, &o.name, &snapshot, &p.name)
            .await
    {
        tracing::warn!(agent = %o.name, snapshot, error = %e.1.message, "the forks' snapshot was kept");
    }
    let agents: Vec<Value> = names
        .iter()
        .zip(made)
        .map(|(n, r)| match r {
            Ok(_) => json!({"name": n}),
            Err(e) => json!({"name": n, "error": {"code": e.1.code, "message": e.1.message}}),
        })
        .collect();
    let snapshot = if own { None } else { Some(snapshot) };
    Ok((
        StatusCode::CREATED,
        Json(json!({"agents": agents, "snapshot": snapshot})),
    )
        .into_response())
}

/// `GET agents/{name}/snapshots`: the agent's snapshots, oldest first.
pub async fn list_snapshots(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
) -> Result<Json<Value>, ApiErr> {
    let (mgr, tenant) = snapshot_call(&s, &p, &o.group, &o.version, &o.plural)?;
    let items = mgr.snapshots(&tenant, &o.name).await?;
    Ok(Json(json!({ "items": items })))
}

/// `DELETE agents/{name}/snapshots/{snapshot}`.
pub async fn delete_snapshot(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<SnapshotPath>,
) -> Result<Json<Value>, ApiErr> {
    let (mgr, tenant) = snapshot_call(&s, &p, &o.group, &o.version, &o.plural)?;
    mgr.delete_snapshot(&tenant, &o.name, &o.snapshot, &p.name)
        .await?;
    Ok(Json(json!({ "deleted": o.snapshot })))
}

/// `POST agents/{name}/rollback`: put the agent back to one of its snapshots.
pub async fn rollback(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Json(b): Json<RollbackBody>,
) -> Result<Json<Value>, ApiErr> {
    let (mgr, tenant) = snapshot_call(&s, &p, &o.group, &o.version, &o.plural)?;
    mgr.rollback(&tenant, &o.name, &b.snapshot, &p.name)
        .await
        .map(Json)
}
