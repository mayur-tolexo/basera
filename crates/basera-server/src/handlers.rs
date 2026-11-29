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
use basera_store::{Apply, Key, Outcome};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Debug, Deserialize)]
pub struct KindPath {
    group: String,
    version: String,
    plural: String,
}

#[derive(Debug, Deserialize)]
pub struct ObjectPath {
    group: String,
    version: String,
    plural: String,
    name: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListQuery {
    #[serde(default)]
    watch: bool,
    resource_version: Option<i64>,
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
}

pub async fn discovery(State(s): State<AppState>) -> Json<Vec<ApiResource>> {
    Json(s.registry.discovery())
}

fn kind(s: &AppState, group: &str, version: &str, plural: &str) -> Result<Arc<KindInfo>, ApiErr> {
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
fn tenant_for(p: &Principal, info: &KindInfo) -> Result<String, ApiErr> {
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

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, ApiErr> + Send + 'static,
) -> Result<T, ApiErr> {
    tokio::task::spawn_blocking(f).await?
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
    let store = s.store.clone();
    let (items, head) = blocking(move || Ok(store.list(&tenant, &info.group, &info.kind)?)).await?;
    Ok(Json(json!({"resourceVersion": head.to_string(), "items": items})).into_response())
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
    found
        .map(Json)
        .ok_or_else(|| ApiErr::not_found(format!("{} not found", o.name)))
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

pub async fn put_one(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    body: Bytes,
) -> Result<Response, ApiErr> {
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let obj: Object =
        serde_json::from_slice(&body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))?;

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
    let body_tenant = obj.metadata.tenant.as_deref().unwrap_or(&tenant);
    if body_tenant != tenant {
        return Err(ApiErr::forbidden(
            "tenant_mismatch",
            "metadata.tenant is set by the server from your identity",
        ));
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

    let mut new_kind = None;
    let initial_status = match info.builtin {
        Some(Builtin::Agent) => json!({"phase": Phase::Created}),
        Some(Builtin::ResourceDefinition) => {
            let spec: ResourceDefinitionSpec = serde_json::from_value(obj.spec.clone())
                .map_err(|e| ApiErr::invalid(e.to_string(), vec![]))?;
            let compiled = registry::compile(&o.name, &spec)
                .map_err(|e| ApiErr::invalid("invalid definition", e))?;
            s.registry
                .check_conflict(&compiled)
                .map_err(|e| ApiErr::new(StatusCode::CONFLICT, "conflict", e))?;
            new_kind = Some(compiled);
            json!({})
        }
        None => json!({}),
    };

    let store = s.store.clone();
    let principal = p.name.clone();
    let info2 = info.clone();
    let (saved, outcome) = blocking(move || {
        Ok(store.apply(Apply {
            key: store_key(&info2, &tenant, &o.name),
            api_version: &api_version,
            spec: &obj.spec,
            labels: &obj.metadata.labels,
            initial_status,
            expected_rv: obj.resource_version(),
            principal: &principal,
        })?)
    })
    .await?;
    if let Some(k) = new_kind {
        s.registry.register(k).map_err(ApiErr::internal)?;
    }
    let code = if outcome == Outcome::Created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((code, Json(saved)).into_response())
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
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let b: StatusBody =
        serde_json::from_slice(&body).map_err(|e| ApiErr::bad_request(format!("body: {e}")))?;
    if !b.status.is_object() {
        return Err(ApiErr::bad_request("status must be an object"));
    }
    let expected_rv = match b.metadata.and_then(|m| m.resource_version) {
        Some(rv) => Some(
            rv.parse::<i64>()
                .map_err(|_| ApiErr::bad_request("resourceVersion must be a number"))?,
        ),
        None => None,
    };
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
                if !is_agent {
                    return Ok(());
                }
                let from: Phase =
                    serde_json::from_value(old["phase"].clone()).map_err(|e| e.to_string())?;
                let to: Phase =
                    serde_json::from_value(new["phase"].clone()).map_err(|e| e.to_string())?;
                if from.can_transition_to(to) {
                    Ok(())
                } else {
                    Err(format!(
                        "{from:?} -> {to:?} is not a legal agent transition"
                    ))
                }
            },
        )?)
    })
    .await?;
    Ok(Json(obj))
}

pub async fn delete_one(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Query(q): Query<DeleteQuery>,
) -> Result<Json<Object>, ApiErr> {
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let store = s.store.clone();
    let principal = p.name.clone();
    let info2 = info.clone();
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

pub async fn events(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(o): Path<ObjectPath>,
    Query(q): Query<EventsQuery>,
) -> Result<Response, ApiErr> {
    let info = kind(&s, &o.group, &o.version, &o.plural)?;
    let tenant = tenant_for(&p, &info)?;
    let store = s.store.clone();
    let info2 = info.clone();
    let wanted: Option<String> = q.uid.clone();
    let name = o.name.clone();
    let uid: String = blocking(move || -> Result<String, ApiErr> {
        let current = store.get(store_key(&info2, &tenant, &name))?;
        let Some(uid) = wanted else {
            return current.and_then(|obj| obj.metadata.uid).ok_or_else(|| {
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
    .await?;
    if q.watch {
        return Ok(watch::object(s, uid, q.since).await);
    }
    let store = s.store.clone();
    let evs = blocking(move || Ok(store.events_for_uid(&uid, q.since, 1000)?)).await?;
    Ok(Json(
        evs.into_iter()
            .map(watch::journal_event)
            .collect::<Vec<_>>(),
    )
    .into_response())
}
