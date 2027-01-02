//! The router's HTTP API: the Basera API, spread over chunks.

use crate::forward;
use crate::state::{AgentRoute, Principal, Router};
use axum::body::Bytes;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Extension, Json};
use basera_cluster::{AgentRow, Need, NewAgent, Phase, Placed, StoreError};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

pub(crate) const AGENTS: &str = "/apis/basera.dev/v1alpha1/agents";
/// Objects are buffered to place and store them; chunks refuse larger ones anyway.
const MAX_OBJECT: usize = 1 << 20;

pub fn error(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({"code": code, "message": message.into(), "details": []})),
    )
        .into_response()
}

pub(crate) fn store_error(e: StoreError) -> Response {
    match e {
        StoreError::Unavailable(m) => {
            error(StatusCode::SERVICE_UNAVAILABLE, "store_unavailable", m)
        }
        StoreError::Conflict(m) => error(StatusCode::CONFLICT, "conflict", m),
        StoreError::Other(m) => error(StatusCode::INTERNAL_SERVER_ERROR, "store_error", m),
    }
}

/// Whether a chunk streams this agent call's body rather than buffering it: raw files, ports.
fn streams(path: &str) -> bool {
    let call = path
        .strip_prefix(AGENTS)
        .and_then(|r| r.strip_prefix('/'))
        .and_then(|r| r.split_once('/'))
        .map_or("", |(_, call)| call);
    call == "files/raw" || call.starts_with("ports/")
}

pub(crate) fn chunk_unavailable(endpoint: &str, e: impl std::fmt::Display) -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "chunk_unavailable",
        format!("{endpoint}: {e}"),
    )
}

pub fn api(r: Router) -> axum::Router {
    let authed = axum::Router::new()
        .route(AGENTS, get(list_agents))
        .route(
            &format!("{AGENTS}/{{name}}"),
            put(put_agent)
                .get(agent_call)
                .delete(delete_agent)
                .layer(axum::extract::DefaultBodyLimit::max(MAX_OBJECT)),
        )
        .route(&format!("{AGENTS}/{{name}}/status"), put(agent_call))
        .route(&format!("{AGENTS}/{{name}}/events"), get(agent_call))
        .route(&format!("{AGENTS}/{{name}}/tools"), get(agent_call))
        .route(&format!("{AGENTS}/{{name}}/exec"), post(agent_call))
        .route(
            &format!("{AGENTS}/{{name}}/interpreter/run"),
            post(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/interpreters"),
            get(agent_call).post(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/interpreters/{{context}}"),
            axum::routing::delete(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/interpreters/{{context}}/restart"),
            post(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/processes/logs"),
            post(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/files/raw"),
            get(agent_call).put(agent_call),
        )
        .route(&format!("{AGENTS}/{{name}}/files/watch"), post(agent_call))
        .route(&format!("{AGENTS}/{{name}}/attach"), get(agent_call))
        .route(&format!("{AGENTS}/{{name}}/display"), get(agent_call))
        .route(
            &format!("{AGENTS}/{{name}}/display/screenshot"),
            get(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/display/actions"),
            post(agent_call),
        )
        .route(&format!("{AGENTS}/{{name}}/display/vnc"), get(agent_call))
        .route(
            &format!("{AGENTS}/{{name}}/display/control"),
            get(agent_call).post(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/display/control/wait"),
            get(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/devtools/{{*rest}}"),
            axum::routing::any(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/display/windows"),
            get(agent_call),
        )
        .route(&format!("{AGENTS}/{{name}}/display/a11y"), get(agent_call))
        .route(&format!("{AGENTS}/{{name}}/display/text"), get(agent_call))
        .route(&format!("{AGENTS}/{{name}}/display/marks"), get(agent_call))
        .route(
            &format!("{AGENTS}/{{name}}/recording"),
            get(crate::recording::serve),
        )
        .route(
            &format!("{AGENTS}/{{name}}/recording/frames/{{frame}}"),
            get(crate::recording::serve),
        )
        .route(
            &format!("{AGENTS}/{{name}}/recording/export"),
            get(crate::recording::serve),
        )
        .route(&format!("{AGENTS}/{{name}}/ports"), get(crate::ports::list))
        .route(
            &format!("{AGENTS}/{{name}}/ports/{{port}}/connect"),
            get(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/ports/{{port}}/proxy"),
            axum::routing::any(agent_call),
        )
        // A wildcard never matches an empty rest, so `proxy/` is a route of its own.
        .route(
            &format!("{AGENTS}/{{name}}/ports/{{port}}/proxy/"),
            axum::routing::any(agent_call),
        )
        .route(
            &format!("{AGENTS}/{{name}}/ports/{{port}}/proxy/{{*rest}}"),
            axum::routing::any(agent_call),
        )
        .route(&format!("{AGENTS}/{{name}}/stats"), get(agent_stats))
        .route(
            &format!("{AGENTS}/{{name}}/snapshots"),
            get(crate::named::list).post(crate::named::create),
        )
        .route(
            &format!("{AGENTS}/{{name}}/snapshots/{{snapshot}}"),
            axum::routing::delete(crate::named::delete),
        )
        .route(
            &format!("{AGENTS}/{{name}}/rollback"),
            post(crate::named::rollback),
        )
        .route(
            &format!("{AGENTS}/{{name}}/forks"),
            post(crate::named::forks),
        )
        .route(
            &format!("{AGENTS}/{{name}}/tools/{{tool}}"),
            post(crate::named::tool),
        )
        .route("/apis", get(discovery))
        .route(
            "/apis/{group}/{version}/{plural}",
            get(crate::shared::list_objects),
        )
        .route(
            "/apis/{group}/{version}/{plural}/{name}",
            put(crate::shared::put_object)
                .get(crate::shared::get_object)
                .delete(crate::shared::delete_object)
                .layer(axum::extract::DefaultBodyLimit::max(MAX_OBJECT)),
        )
        .route(
            "/tokens",
            get(crate::tokens::list).post(crate::tokens::create),
        )
        .route("/tokens/{id}", axum::routing::delete(crate::tokens::revoke))
        .route("/capacity", get(crate::tokens::capacity))
        .route("/cluster/v1/pools", get(crate::pools::list))
        .route("/cluster/v1/events", get(crate::events::stream))
        .route("/cluster/v1/routes", get(crate::events::routes))
        .route("/cluster/v1/audit", get(crate::audit::read))
        .route(
            "/cluster/v1/pools/{id}",
            put(crate::pools::put).delete(crate::pools::delete),
        )
        .route(
            "/cluster/v1/pools/{id}/scaling",
            put(crate::pools::put_scaling).delete(crate::pools::delete_scaling),
        )
        .route(
            "/cluster/v1/tenants/{id}",
            put(crate::pools::put_tenant).delete(crate::pools::delete_tenant),
        )
        .layer(axum::middleware::from_fn_with_state(
            r.clone(),
            authenticate,
        ));
    let chunks = axum::Router::new()
        .route("/cluster/v1/lease", post(crate::chunk_api::lease))
        .route(
            "/cluster/v1/snapshots/upload",
            post(crate::chunk_api::upload),
        )
        .route("/cluster/v1/snapshots/warm", post(crate::chunk_api::warm))
        .route(
            "/cluster/v1/recordings/upload",
            post(crate::recording::upload),
        )
        .route(
            "/cluster/v1/snapshots/record",
            post(crate::chunk_api::record),
        )
        .route(
            "/cluster/v1/snapshots/abandon",
            post(crate::chunk_api::abandon),
        )
        .route(
            "/cluster/v1/snapshots/release",
            post(crate::chunk_api::release),
        )
        .route(
            "/cluster/v1/backups/upload",
            post(crate::chunk_api::upload_backup),
        )
        .route(
            "/cluster/v1/backups/record",
            post(crate::chunk_api::record_backup),
        )
        .route("/cluster/v1/placements", post(crate::chunk_api::placements))
        .route(
            "/cluster/v1/snapshots/rescue",
            post(crate::chunk_api::rescue),
        )
        .route(
            "/cluster/v1/snapshots/rescued",
            post(crate::chunk_api::rescued),
        )
        .route("/cluster/v1/audit/ship", post(crate::audit::ship))
        .layer(axum::middleware::from_fn_with_state(
            r.clone(),
            crate::chunk_api::authenticate,
        ));
    axum::Router::new()
        .merge(authed)
        .merge(chunks)
        // The token in the path is the credential.
        .route(
            "/cluster/v1/blobs/{token}",
            put(crate::chunk_api::put_blob).get(crate::chunk_api::get_blob),
        )
        .route(
            "/cluster/v1/uploads/{token}/start",
            post(crate::uploads::start),
        )
        .route(
            "/cluster/v1/uploads/{token}/part",
            post(crate::uploads::part),
        )
        .route(
            "/cluster/v1/uploads/{token}/complete",
            post(crate::uploads::complete),
        )
        .route(
            "/cluster/v1/uploads/{token}/abort",
            post(crate::uploads::abort),
        )
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready))
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state(r.clone())
        // Inside the handoff and preview proxies: their traffic is agents' apps, not this API.
        .layer(axum::middleware::from_fn(crate::metrics::track))
        .layer(axum::middleware::from_fn_with_state(
            r.clone(),
            crate::handoff::by_path,
        ))
        .layer(axum::middleware::from_fn_with_state(
            crate::ports::Hosts { r },
            crate::ports::by_host,
        ))
}

/// `GET /readyz`: fails once the router is stopping, so it is taken out of load balancing while
/// it still serves. `/healthz` stays the liveness check.
async fn ready(State(r): State<Router>) -> Response {
    if r.draining() {
        (StatusCode::SERVICE_UNAVAILABLE, "stopping").into_response()
    } else {
        "ok".into_response()
    }
}

async fn authenticate(
    State(r): State<Router>,
    mut req: Request,
    next: axum::middleware::Next,
) -> Response {
    let h = req.headers();
    let token = h
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .or_else(|| h.get("x-basera-token").and_then(|v| v.to_str().ok()))
        .map(str::to_owned);
    let Some(token) = token else {
        return error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            "missing bearer token",
        );
    };
    match r.authenticate(&token).await {
        Ok(mut p) => {
            // A platform admin acting for an end user names them; the journal records that.
            if let Some(v) = req.headers().get(basera_core::audit::PRINCIPAL_HEADER) {
                if !p.platform_admin {
                    return error(
                        StatusCode::FORBIDDEN,
                        "principal_not_allowed",
                        "only a platform admin may name the principal it acts for",
                    );
                }
                match v
                    .to_str()
                    .ok()
                    .and_then(basera_core::audit::Principal::from_header)
                {
                    Some(named) => p.name = named.encode(),
                    None => {
                        return error(
                            StatusCode::BAD_REQUEST,
                            "invalid_principal",
                            "the principal header must be a name of 1 to 256 printable \
                             characters, or JSON {id, kind, extra} with at most 16 extra details",
                        );
                    }
                }
            }
            req.extensions_mut().insert(p);
            next.run(req).await
        }
        Err(crate::state::AuthError::Invalid(why)) => {
            error(StatusCode::UNAUTHORIZED, "unauthenticated", why)
        }
        Err(crate::state::AuthError::Unavailable) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "store_unavailable",
            "the token can't be checked right now",
        ),
    }
}

/// What an agent counts as, per field as a chunk counts it: its own resources, then its
/// class's, then the default. Its devices are its own map, else its class's.
fn need_of(r: &Router, v: &Value, class: Option<&Value>) -> Need {
    let pick = |field: &str| {
        v["spec"]["resources"][field]
            .as_str()
            .or_else(|| class.and_then(|c| c["spec"]["resources"][field].as_str()))
            .map(str::to_owned)
    };
    let d = &r.config().default_need;
    let devices = |v: &Value| -> basera_cluster::Devices {
        v["resources"]["accelerators"]
            .as_object()
            .map(|m| {
                m.iter()
                    .filter_map(|(k, n)| Some((k.clone(), n.as_i64().filter(|n| *n > 0)?)))
                    .collect()
            })
            .unwrap_or_default()
    };
    let own = devices(&v["spec"]);
    Need {
        devices: if own.is_empty() {
            class.map(|c| devices(&c["spec"])).unwrap_or_default()
        } else {
            own
        },
        cpu_millis: pick("cpu")
            .as_deref()
            .and_then(basera_core::quantity::parse_cpu)
            .map_or(d.cpu_millis, |c| c as i64),
        memory_bytes: pick("memory")
            .as_deref()
            .and_then(basera_core::quantity::parse_memory)
            .map_or(d.memory_bytes, |m| m as i64),
        disk_bytes: disk_of(v, class, &pick),
    }
}

/// A chunk's `agents.root_disk` unless configured: what a root agent's root disk is without
/// `rootDisk`.
const DEFAULT_ROOT_DISK: i64 = 10 << 30;

/// The workspace disk plus, for a root agent, its root disk, as the chunk would size them.
fn disk_of(v: &Value, class: Option<&Value>, pick: &dyn Fn(&str) -> Option<String>) -> i64 {
    let bytes = |field: &str| {
        pick(field)
            .as_deref()
            .and_then(basera_core::quantity::parse_memory)
            .map(|b| b as i64)
    };
    let root = v["spec"]["root"]
        .as_bool()
        .or_else(|| class.and_then(|c| c["spec"]["root"].as_bool()))
        .unwrap_or(false);
    let root_disk = if root {
        bytes("rootDisk").unwrap_or(DEFAULT_ROOT_DISK)
    } else {
        0
    };
    bytes("disk").unwrap_or(0) + root_disk
}

/// The agent's AgentClass as stored by routers, preferring the caller's tenant's.
pub(crate) async fn class_of(
    r: &Router,
    tenant: &str,
    v: &Value,
) -> Result<Option<Value>, StoreError> {
    let name = v["spec"]["class"].as_str().unwrap_or("default");
    r.agent_class(tenant, name).await
}

/// The phase an agent is in once its chunk accepted `spec.state`. A frozen agent holds its
/// room as Paused, but only one running when frozen: an asleep one stays Suspended.
pub(crate) fn phase_after(v: &Value) -> Phase {
    match v["spec"]["state"].as_str() {
        Some("Paused" | "Frozen") => Phase::Paused,
        Some("Suspended") => Phase::Suspended,
        _ => Phase::Running,
    }
}

/// `None` when `name` is a valid agent name, else the response refusing it.
fn invalid_name(name: &str) -> Option<Response> {
    basera_core::AgentName::new(name).err().map(|e| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_name",
            e.to_string(),
        )
    })
}

/// `PUT agents/{name}`: create (placing it), or update where it lives.
pub(crate) async fn put_agent(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(resp) = invalid_name(&name) {
        return resp;
    }
    let mut v: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return error(StatusCode::BAD_REQUEST, "invalid_body", e.to_string()),
    };
    if read_while_unreachable(&v) {
        return error(
            StatusCode::CONFLICT,
            "chunk_unreachable",
            format!(
                "agent {name} was read while its chunk was unreachable, so it lacks what only \
                 the chunk knows; read it again once the chunk answers, then retry"
            ),
        );
    }
    // Env values a write leaves out are the stored ones; the row carries them to any chunk.
    if v["spec"]["env"].is_array() {
        let mut stored = match r.store().agent(&p.tenant, &name).await {
            Ok(row) => row.map(|row| row.spec),
            Err(e) => return store_error(e),
        };
        // A new fork may leave out the values it copies from its source, which reads hide.
        if stored.is_none()
            && let Some(src) = v["spec"]["from"]["agent"].as_str()
        {
            stored = match r.store().agent(&p.tenant, src).await {
                Ok(row) => row.map(|row| row.spec),
                Err(e) => return store_error(e),
            };
        }
        if let Some(spec) = v.get_mut("spec")
            && let Err(e) = basera_api::secrets::keep_stored("Agent", spec, stored.as_ref())
        {
            return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid", e);
        }
    }
    if let Some(resp) = crate::ports::normalize(&p.tenant, &name, &mut v["spec"]) {
        return resp;
    }
    if let Some(resp) = crate::shared::bad_hosts(&v["spec"]["policy"]) {
        return resp;
    }
    if let Some(resp) = crate::shared::bad_routes(&v["spec"]) {
        return resp;
    }
    // Counts reach the store's reservations: a bad one is refused before anything is placed.
    if let Some(r) = v["spec"].get("resources").filter(|r| !r.is_null()) {
        let errors = match serde_json::from_value::<basera_api::Resources>(r.clone()) {
            Ok(r) => r.accelerator_errors(),
            Err(e) => vec![format!("resources: {e}")],
        };
        if !errors.is_empty() {
            return error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid",
                format!("invalid resources: {}", errors.join("; ")),
            );
        }
    }
    let class = match class_of(&r, &p.tenant, &v).await {
        Ok(c) => c,
        Err(e) => return store_error(e),
    };
    if let Some(why) = display_refused(&v, class.as_ref()) {
        return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid", why);
    }
    if let Some(why) = crate::recording::refused(&r, &v["spec"]) {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "recording_unavailable",
            why,
        );
    }
    let need = need_of(&r, &v, class.as_ref());
    let path = format!("{AGENTS}/{name}");
    match r.route(&p.tenant, &name).await {
        Ok(Some(_)) => update(&r, &p, &name, &v, need, &headers).await,
        // No route: a new agent, or one with no chunk (its chunk was lost).
        Ok(None) => match r.store().agent(&p.tenant, &name).await {
            Ok(Some(row))
                if row.chunk_id.is_none() || matches!(row.phase, Phase::Lost | Phase::Failed) =>
            {
                match unreachable(&r, &row) {
                    // Waiting for its lost chunk, or failed: nothing to update, as calls are told.
                    Some(resp) => resp,
                    // Its chunk was lost: an update, not a create (nor counted as one).
                    None => update(&r, &p, &name, &v, need, &headers).await,
                }
            }
            Ok(_) => {
                let selector = crate::place::selector_of(&v["spec"], class.as_ref());
                let warm = warm_key_of(&p.tenant, &v, class.as_ref());
                let from_warm = from_warm_source(&v, class.as_ref());
                create(
                    &r, &p, &name, &v, need, selector, warm, from_warm, &path, &headers,
                )
                .await
            }
            Err(e) => store_error(e),
        },
        Err(e) => store_error(e),
    }
}

/// Why the agent's display (its own, else its class's) can't be, if it can't: its size, or too
/// little memory for it. A chunk checks its runtime has displays.
fn display_refused(v: &Value, class: Option<&Value>) -> Option<String> {
    use basera_api::display::{DisplaySpec, MIN_MEMORY_BYTES};
    let set = |spec: &Value| spec.get("display").filter(|d| !d.is_null()).cloned();
    let d = set(&v["spec"]).or_else(|| class.and_then(|c| set(&c["spec"])))?;
    let d: DisplaySpec = match serde_json::from_value(d) {
        Ok(d) => d,
        Err(e) => return Some(format!("spec.display: {e}")),
    };
    if let Some(why) = d.error() {
        return Some(format!("spec.display: {why}"));
    }
    let memory = v["spec"]["resources"]["memory"]
        .as_str()
        .or_else(|| class.and_then(|c| c["spec"]["resources"]["memory"].as_str()))
        .and_then(basera_core::quantity::parse_memory);
    memory.filter(|m| *m < MIN_MEMORY_BYTES).map(|m| {
        format!(
            "an agent with a display needs at least {} MiB of memory; it has {} MiB",
            MIN_MEMORY_BYTES >> 20,
            m >> 20
        )
    })
}

/// The warm slot key a new agent can claim under, when its class keeps a pool and the agent
/// sets nothing a slot fixed at boot (RFC-0005).
fn warm_key_of(tenant: &str, v: &Value, class: Option<&Value>) -> Option<String> {
    let class: basera_api::AgentClassSpec = serde_json::from_value(class?["spec"].clone()).ok()?;
    let spec: basera_api::AgentSpec = serde_json::from_value(v["spec"].clone()).ok()?;
    spec.takes_warm_slot(&class)
        .then(|| basera_api::warm_key(tenant, &spec.class))
}

/// Whether the agent's `from` is its class's `warmFrom`: the chunk it lands on forks it from
/// that snapshot itself, slot or none.
fn from_warm_source(v: &Value, class: Option<&Value>) -> bool {
    let class = class
        .and_then(|c| serde_json::from_value::<basera_api::AgentClassSpec>(c["spec"].clone()).ok());
    let spec = serde_json::from_value::<basera_api::AgentSpec>(v["spec"].clone()).ok();
    match (spec, class) {
        (Some(spec), Some(class)) => spec.from.is_some() && spec.from == class.warm_from,
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn create(
    r: &Router,
    p: &Principal,
    name: &str,
    v: &Value,
    need: Need,
    selector: std::collections::BTreeMap<String, String>,
    warm: Option<String>,
    from_warm: bool,
    path: &str,
    headers: &HeaderMap,
) -> Response {
    let req = crate::plugins::request(
        crate::plugins::Action::Create,
        &p.tenant,
        name,
        &v["spec"],
        need.clone(),
    );
    if let Err(resp) = r.admit(&req).await {
        return resp;
    }
    let Some(from) = v["spec"].get("from").filter(|f| !f.is_null()).cloned() else {
        return place_new(r, p, name, v, need, selector, warm, path, headers, None).await;
    };
    // From its class's warmFrom: placed like a new agent, where a slot restored from that
    // snapshot may wait.
    if from_warm {
        return place_new(r, p, name, v, need, selector, warm, path, headers, None).await;
    }
    // A fork runs to its end even if the caller hangs up, so a snapshot it took is always
    // deleted.
    let (r, p, name, v, path, headers) = (
        r.clone(),
        p.clone(),
        name.to_owned(),
        v.clone(),
        path.to_owned(),
        headers.clone(),
    );
    let job = async move {
        // Its snapshot is found before anything is placed, so a missing one leaves nothing.
        let fork = match crate::named::plan_fork(&r, &p, &name, &from).await {
            Ok(plan) => plan,
            Err(resp) => return resp,
        };
        let resp = place_new(
            &r,
            &p,
            &name,
            &v,
            need,
            selector,
            None,
            &path,
            &headers,
            Some(&fork),
        )
        .await;
        if let Some((uid, s)) = &fork.temporary {
            crate::named::drop_temporary(&r, &p.tenant, uid, s).await;
        }
        resp
    };
    tokio::spawn(job)
        .await
        .unwrap_or_else(|e| error(StatusCode::INTERNAL_SERVER_ERROR, "internal", e.to_string()))
}

/// Places a new agent on a chunk with room and creates it there; a fork is created asleep,
/// given its snapshot, then set to the caller's state.
#[allow(clippy::too_many_arguments)]
async fn place_new(
    r: &Router,
    p: &Principal,
    name: &str,
    v: &Value,
    need: Need,
    selector: std::collections::BTreeMap<String, String>,
    warm: Option<String>,
    path: &str,
    headers: &HeaderMap,
    fork: Option<&crate::named::ForkPlan>,
) -> Response {
    let pools = r.pools_for(&p.tenant);
    if pools.is_empty() {
        return error(
            StatusCode::FORBIDDEN,
            "no_capacity_assigned",
            format!("tenant {} has no pool to run agents in", p.tenant),
        );
    }
    let mut agent = NewAgent {
        tenant: p.tenant.clone(),
        name: name.to_owned(),
        uid: uuid::Uuid::now_v7().to_string(),
        pool: String::new(),
        spec: v["spec"].clone(),
        need: need.clone(),
    };
    let mut rng = seed();
    let placement = crate::place::PlacementRequest {
        pools,
        need: need.clone(),
        selector,
        warm: warm.clone(),
    };
    // A scaled pool below its max is growing: wait a little for its next chunk.
    let deadline = std::time::Instant::now() + r.config().capacity_wait;
    // A chunk still fenced after the wait: if none takes the agent, its answer says why, not 507.
    let mut fenced: Option<Response> = None;
    loop {
        let list = crate::place::place(
            &|p: &str| r.strategy_for(p),
            &placement,
            &r.chunks(),
            chrono::Utc::now(),
            &mut |n| next(&mut rng) % n,
        );
        for chunk_id in list {
            let Some(chunk) = r.chunk(&chunk_id) else {
                continue;
            };
            agent.pool = chunk.pool.clone();
            match r.store().place(&agent, &chunk_id).await {
                Err(e) => return store_error(e),
                Ok(Placed::NoRoom) => continue,
                Ok(Placed::Exists(_)) => {
                    // Another router created it first, or it was suspended off a lost chunk: this
                    // request is an update of that agent.
                    return update(r, p, name, v, need, headers).await;
                }
                Ok(Placed::Created(row)) => {
                    r.add_pending(&chunk_id, need.clone());
                    r.add_pending_disk(&chunk_id, need.disk_bytes);
                    if let Some(key) = &warm {
                        r.take_warm(&chunk_id, key);
                    }
                    // A fork is created asleep, given its snapshot, then woken.
                    let mut first = crate::wake::with_placement(v, &row);
                    if fork.is_some() {
                        first["spec"]["state"] = json!("Suspended");
                    }
                    // A chunk fenced until its next renewal (the store was away) ran nothing: wait
                    // for that renewal rather than fail the create.
                    let mut to: forward::Dest<'_> = (&chunk).into();
                    to.resend_fenced = true;
                    let resp = match forward::send(
                        r,
                        to,
                        p,
                        Method::PUT,
                        path,
                        headers,
                        serde_json::to_vec(&first).unwrap_or_default(),
                    )
                    .await
                    {
                        Ok(resp) => resp,
                        Err(e) if e.is_connect() => {
                            let _ = r.store().delete_agent(&p.tenant, name).await;
                            r.add_pending(&chunk_id, need.negated());
                            r.add_pending_disk(&chunk_id, -need.disk_bytes);
                            tracing::warn!(chunk = %chunk_id, error = %e, "chunk unreachable on create");
                            continue;
                        }
                        Err(e) => {
                            // The chunk may have the agent: keep the row so a retry updates it there.
                            tracing::warn!(chunk = %chunk_id, error = %e, "create outcome unknown");
                            let mut resp = error(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "outcome_unknown",
                                format!("agent {name} may have been created; retry the request"),
                            );
                            resp.headers_mut()
                                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
                            return resp;
                        }
                    };
                    let resp = match fork {
                        Some(plan) if resp.status().is_success() => {
                            fork_onto(r, p, &chunk, name, v, &row, plan, headers, resp).await
                        }
                        _ => resp,
                    };
                    let status = resp.status();
                    if status.is_success() {
                        let to = match phase_after(v) {
                            Phase::Paused => Phase::Suspended,
                            to => to,
                        };
                        let release = to == Phase::Suspended;
                        if let Err(e) = r
                            .store()
                            .set_phase(&p.tenant, name, &[Phase::Starting], to, release)
                            .await
                        {
                            tracing::warn!(error = %e, "could not record the new agent's phase");
                        }
                        r.remember(
                            &p.tenant,
                            name,
                            AgentRoute {
                                chunk_id: chunk_id.clone(),
                                pool: chunk.pool.clone(),
                                endpoint: chunk.endpoint.clone(),
                                phase: to,
                                epoch: row.epoch,
                                uid: row.uid.clone(),
                            },
                        );
                        return with_status(resp, StatusCode::CREATED);
                    }
                    let _ = r.store().delete_agent(&p.tenant, name).await;
                    // Refused: what it was counted as goes back, so the next try may use it.
                    r.add_pending(&chunk_id, need.negated());
                    r.add_pending_disk(&chunk_id, -need.disk_bytes);
                    if status == StatusCode::INSUFFICIENT_STORAGE {
                        continue;
                    }
                    // Still fenced once the wait is up: another chunk may serve it.
                    if status == StatusCode::SERVICE_UNAVAILABLE
                        && resp.headers().contains_key(basera_core::cluster::FENCED)
                    {
                        fenced = Some(resp);
                        continue;
                    }
                    // Its devices went to another agent since the chunk last renewed.
                    if status == StatusCode::CONFLICT && !need.devices.is_empty() {
                        let (parts, body) = resp.into_parts();
                        let bytes = axum::body::to_bytes(body, 64 << 10)
                            .await
                            .unwrap_or_default();
                        let code = serde_json::from_slice::<Value>(&bytes)
                            .ok()
                            .and_then(|v| v["code"].as_str().map(str::to_owned));
                        if code.as_deref() == Some("accelerators_unavailable") {
                            continue;
                        }
                        return Response::from_parts(parts, axum::body::Body::from(bytes));
                    }
                    return resp;
                }
            }
        }
        if !r.may_grow(&placement.pools) || !r.wait_for_room(deadline).await {
            break;
        }
    }
    fenced.unwrap_or_else(|| no_room(&need))
}

/// The answer when no chunk has room: 409 when it is devices that no chunk has free (the API's
/// promise for `resources.accelerators`), else 507.
pub(crate) fn no_room(need: &Need) -> Response {
    if !need.devices.is_empty() {
        let want: Vec<String> = need
            .devices
            .iter()
            .map(|(class, n)| format!("{n} {class}"))
            .collect();
        return error(
            StatusCode::CONFLICT,
            "accelerators_unavailable",
            format!(
                "no chunk in your pools has {} free with {}m CPU and {} MiB",
                want.join(" and "),
                need.cpu_millis,
                need.memory_bytes >> 20
            ),
        );
    }
    error(
        StatusCode::INSUFFICIENT_STORAGE,
        "insufficient_capacity",
        format!(
            "no chunk has room for {}m CPU and {} MiB",
            need.cpu_millis,
            need.memory_bytes >> 20
        ),
    )
}

#[allow(clippy::too_many_arguments)]
async fn update(
    r: &Router,
    p: &Principal,
    name: &str,
    v: &Value,
    need: Need,
    headers: &HeaderMap,
) -> Response {
    let row = match r.store().agent(&p.tenant, name).await {
        Ok(Some(row)) => row,
        Ok(None) => {
            return error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("agent {name} not found"),
            );
        }
        Err(e) => return store_error(e),
    };
    // The chunk can't see other agents' slugs, so a taken one is refused before it hears of it.
    if let Some(resp) = crate::ports::claimed_elsewhere(r, &p.tenant, name, &v["spec"]).await {
        return resp;
    }
    let to = match phase_after(v) {
        Phase::Paused if row.phase == Phase::Suspended => Phase::Suspended,
        to => to,
    };
    let resuming = row.phase == Phase::Suspended && to != Phase::Suspended;
    // Asleep it holds no room, so its new size is recorded before any is taken again.
    if resuming
        && need != row.need
        && let Err(e) = r
            .store()
            .update_spec(&p.tenant, name, &v["spec"], need.clone())
            .await
    {
        return store_error(e);
    }
    if resuming {
        let req = crate::plugins::request(
            crate::plugins::Action::Start,
            &p.tenant,
            name,
            &v["spec"],
            need.clone(),
        );
        if let Err(resp) = r.admit(&req).await {
            return resp;
        }
    }
    // The row, not a cached route, says where the agent lives.
    let live = row
        .chunk_id
        .as_deref()
        .and_then(|id| r.chunk(id))
        .filter(|c| c.live(chrono::Utc::now()));
    let stays = match (&live, resuming) {
        (Some(_), true) => match r.store().reserve_again(&p.tenant, name).await {
            Ok(fits) => fits,
            Err(e) => return store_error(e),
        },
        (Some(_), false) => true,
        (None, _) => false,
    };
    if resuming && !stays {
        // Its chunk is gone or full: move it to one with room.
        return match crate::wake::move_and_start(r, p, row, Some(v), headers).await {
            Ok((_, resp)) => resp,
            Err(resp) => resp,
        };
    }
    let Some(chunk) = live else {
        // Asleep with no chunk (its chunk was lost) and staying asleep: only the spec changes.
        if row.chunk_id.is_none() && row.phase == Phase::Suspended {
            return match r
                .store()
                .update_spec(&p.tenant, name, &v["spec"], need.clone())
                .await
            {
                Ok(()) => Json(v.clone()).into_response(),
                Err(e) => store_error(e),
            };
        }
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "chunk_unavailable",
            format!("the chunk holding agent {name} is unavailable"),
        );
    };
    let route = &AgentRoute {
        chunk_id: chunk.id.clone(),
        pool: chunk.pool.clone(),
        endpoint: chunk.endpoint.clone(),
        phase: row.phase,
        epoch: row.epoch,
        uid: row.uid.clone(),
    };
    if !resuming && to != Phase::Suspended && row.phase.holds_room() && need != row.need {
        match r
            .store()
            .resize_in_place(&p.tenant, name, &v["spec"], need.clone())
            .await
        {
            Ok(true) => r.add_pending(&route.chunk_id, row.need.delta(&need)),
            Ok(false) => return resize_by_moving(r, p, name, v, need, row, route, headers).await,
            Err(e) => return store_error(e),
        }
    }
    if resuming {
        r.add_pending(&route.chunk_id, need.clone());
    }
    let body =
        Bytes::from(serde_json::to_vec(&crate::wake::with_placement(v, &row)).unwrap_or_default());
    let path = format!("{AGENTS}/{name}");
    let resp = match forward::send(r, route.into(), p, Method::PUT, &path, headers, body).await {
        Ok(resp) => resp,
        Err(e) => {
            if resuming {
                let _ = r
                    .store()
                    .set_phase(&p.tenant, name, &[Phase::Starting], Phase::Suspended, true)
                    .await;
                r.add_pending(&route.chunk_id, row.need.negated());
            }
            return chunk_unavailable(&route.endpoint, e);
        }
    };
    if !resp.status().is_success() {
        if resuming {
            let _ = r
                .store()
                .set_phase(&p.tenant, name, &[Phase::Starting], Phase::Suspended, true)
                .await;
            r.add_pending(&route.chunk_id, row.need.negated());
        }
        return resp;
    }
    let from: &[Phase] = if resuming {
        &[Phase::Starting]
    } else {
        &[row.phase]
    };
    let release = to == Phase::Suspended && row.phase.holds_room();
    if row.phase != to || resuming {
        match r
            .store()
            .set_phase(&p.tenant, name, from, to, release)
            .await
        {
            Err(e) => tracing::warn!(error = %e, "could not record the agent's phase"),
            Ok(Some(_)) if release => r.add_pending(&route.chunk_id, row.need.negated()),
            // Its chunk suspended it meanwhile, giving its room back, and has now started it.
            Ok(None) if row.phase == Phase::Paused && to == Phase::Running => {
                match r.store().reserve_again(&p.tenant, name).await {
                    // Starting only when this reserved its room; a concurrent thaw already did.
                    Ok(true) => match r
                        .store()
                        .set_phase(&p.tenant, name, &[Phase::Starting], to, false)
                        .await
                    {
                        Ok(Some(_)) => r.add_pending(&route.chunk_id, need.clone()),
                        Ok(None) => {}
                        Err(e) => tracing::warn!(error = %e, "could not record the agent's phase"),
                    },
                    held => {
                        // No room for it there now: asleep again, a retry moves it to a chunk with room.
                        let mut asleep = v.clone();
                        asleep["spec"]["state"] = json!("Suspended");
                        let body = Bytes::from(
                            serde_json::to_vec(&crate::wake::with_placement(&asleep, &row))
                                .unwrap_or_default(),
                        );
                        let sent =
                            forward::send(r, route.into(), p, Method::PUT, &path, headers, body)
                                .await;
                        if !sent.is_ok_and(|s| s.status().is_success()) {
                            tracing::warn!(agent = %name, "a thawed agent runs without its room recorded");
                        }
                        r.forget(&p.tenant, name);
                        return match held {
                            Err(e) => store_error(e),
                            Ok(_) => error(
                                StatusCode::CONFLICT,
                                "conflict",
                                format!("agent {name} was suspended as it was thawed; try again"),
                            ),
                        };
                    }
                }
            }
            Ok(_) => {}
        }
    }
    if let Err(e) = r
        .store()
        .update_spec(&p.tenant, name, &v["spec"], need.clone())
        .await
    {
        // Another agent took a slug since the check above: the caller must hear of it.
        if let StoreError::Conflict(m) = e {
            return error(StatusCode::CONFLICT, "conflict", m);
        }
        tracing::warn!(error = %e, "could not record the agent's spec");
    }
    r.forget(&p.tenant, name);
    resp
}

/// A running agent grows past its chunk's room: suspended where it is, given its new size, and
/// woken on a chunk with room from the snapshot it took. Without a snapshot store it can't move.
#[allow(clippy::too_many_arguments)]
async fn resize_by_moving(
    r: &Router,
    p: &Principal,
    name: &str,
    v: &Value,
    need: Need,
    row: AgentRow,
    route: &AgentRoute,
    headers: &HeaderMap,
) -> Response {
    if r.config().snapshots.is_none() {
        return error(
            StatusCode::INSUFFICIENT_STORAGE,
            "insufficient_capacity",
            format!(
                "agent {name}'s chunk has no room for its new size, and without a snapshot store \
                 it can't move to one that has"
            ),
        );
    }
    let before = row.snapshot_seq;
    let mut asleep = v.clone();
    asleep["spec"]["state"] = json!("Suspended");
    let body = Bytes::from(
        serde_json::to_vec(&crate::wake::with_placement(&asleep, &row)).unwrap_or_default(),
    );
    let path = format!("{AGENTS}/{name}");
    match forward::send(r, route.into(), p, Method::PUT, &path, headers, body).await {
        Ok(resp) if resp.status().is_success() => {}
        Ok(resp) => return resp,
        Err(e) => return chunk_unavailable(&route.endpoint, e),
    }
    match r
        .store()
        .set_phase(&p.tenant, name, &[row.phase], Phase::Suspended, true)
        .await
    {
        Ok(Some(_)) => r.add_pending(&route.chunk_id, row.need.negated()),
        Ok(None) => {
            return error(
                StatusCode::CONFLICT,
                "conflict",
                format!("agent {name} changed while it was being resized; try again"),
            );
        }
        Err(e) => return store_error(e),
    }
    if let Err(e) = r
        .store()
        .update_spec(&p.tenant, name, &v["spec"], need.clone())
        .await
    {
        return store_error(e);
    }
    r.forget(&p.tenant, name);
    // Frozen by its owner, it stays asleep at its new size until set Running.
    if phase_after(v) == Phase::Paused {
        return Json(v.clone()).into_response();
    }
    // The snapshot taken by this suspend, not an older one or a backup, is what it wakes from.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let row = loop {
        match r.store().agent(&p.tenant, name).await {
            Ok(Some(now))
                if now.snapshot_seq > before
                    && now.snapshot_current
                    && !now.snapshot_pending
                    && now.snapshot_ref.is_some() =>
            {
                break now;
            }
            Ok(Some(_)) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Ok(Some(_)) => {
                return error(
                    StatusCode::ACCEPTED,
                    "resize_pending",
                    format!(
                        "agent {name} is suspended with its new size; its snapshot is not stored \
                         yet, and it wakes on a chunk with room at its next call"
                    ),
                );
            }
            Ok(None) => {
                return error(
                    StatusCode::NOT_FOUND,
                    "not_found",
                    format!("agent {name} not found"),
                );
            }
            Err(e) => return store_error(e),
        }
    };
    match crate::wake::move_and_start(r, p, row, Some(v), headers).await {
        Ok((_, resp)) => resp,
        Err(resp) => resp,
    }
}

/// The rest of a fork once the chunk holds it asleep (`created`): restore the snapshot, then
/// apply the caller's own state. A failed step removes it from the chunk again.
#[allow(clippy::too_many_arguments)]
async fn fork_onto(
    r: &Router,
    p: &Principal,
    chunk: &crate::state::ChunkView,
    name: &str,
    v: &Value,
    row: &basera_cluster::AgentRow,
    plan: &crate::named::ForkPlan,
    headers: &HeaderMap,
    created: Response,
) -> Response {
    let mut headers = headers.clone();
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    let send = |method: Method, path: String, body: Value| {
        let headers = headers.clone();
        async move {
            let body = serde_json::to_vec(&body).unwrap_or_default();
            match forward::send(r, chunk.into(), p, method, &path, &headers, body).await {
                Ok(resp) if resp.status().is_success() => Ok(resp),
                Ok(resp) => Err(resp),
                Err(e) => Err(chunk_unavailable(&chunk.endpoint, e)),
            }
        }
    };
    let mut restore =
        json!({"snapshot": plan.snapshot_ref, "url": plan.url, "forked_from": plan.from});
    // Only for a sealed snapshot: a chunk older than encryption refuses the field.
    if let Some(uid) = &plan.source_uid {
        restore["forked_from_uid"] = json!(uid);
    }
    let mut done = send(
        Method::POST,
        format!("/cluster/v1/agents/{name}/restore"),
        restore,
    )
    .await
    .map(|_| created);
    if done.is_ok() && phase_after(v) != Phase::Suspended {
        let body = crate::wake::with_placement(v, row);
        done = send(Method::PUT, format!("{AGENTS}/{name}"), body).await;
    }
    match done {
        Ok(resp) => resp,
        Err(resp) => {
            let _ = forward::send(
                r,
                chunk.into(),
                p,
                Method::DELETE,
                &format!("{AGENTS}/{name}"),
                &HeaderMap::new(),
                "",
            )
            .await;
            resp
        }
    }
}

fn with_status(resp: Response, status: StatusCode) -> Response {
    let (mut parts, body) = resp.into_parts();
    parts.status = status;
    Response::from_parts(parts, body)
}

/// Where `name` lives, failing fast when its chunk's lease has lapsed.
pub(crate) async fn live_route(
    r: &Router,
    p: &Principal,
    name: &str,
) -> Result<AgentRoute, Box<Response>> {
    let route = match r.route(&p.tenant, name).await {
        Ok(Some(route)) => route,
        Ok(None) => {
            return Err(Box::new(error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("agent {name} not found"),
            )));
        }
        Err(e) => return Err(Box::new(store_error(e))),
    };
    match r.chunk(&route.chunk_id) {
        Some(c) if c.live(chrono::Utc::now()) => Ok(route),
        _ => {
            // Declared lost since this router last read the chunks: say what that means.
            if let Ok(Some(row)) = r.store().agent(&p.tenant, name).await
                && let Some(resp) = unreachable(r, &row)
            {
                return Err(Box::new(resp));
            }
            Err(Box::new(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "chunk_unavailable",
                format!("the chunk holding agent {name} is unavailable"),
            )))
        }
    }
}

/// Whether a path is safe to forward: the HTTP client resolves `..` before sending, which would
/// turn a port's path into another agent route.
pub(crate) fn proxy_path_ok(path: &str) -> bool {
    !basera_api::ports::climbs(path)
}

/// `GET .../agents/{name}/stats`: from the chunk holding the agent; never wakes one. An agent
/// whose chunk was lost has nothing running and no recent usage on any chunk.
pub(crate) async fn agent_stats(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(params): Path<Vec<(String, String)>>,
    req: Request,
) -> Response {
    let Some(name) = params
        .iter()
        .find(|(k, _)| k == "name")
        .map(|(_, v)| v.clone())
    else {
        return error(StatusCode::NOT_FOUND, "not_found", "no agent");
    };
    if !plain_name(&name) {
        return error(StatusCode::BAD_REQUEST, "invalid_name", "bad agent name");
    }
    match r.route(&p.tenant, &name).await {
        Ok(Some(_)) => agent_call(State(r), Extension(p), Path(params), req).await,
        Ok(None) => match r.store().agent(&p.tenant, &name).await {
            Ok(Some(_)) => Json(json!({
                "last_activity": null, "cpu_seconds": 0.0, "memory_bytes": 0,
                "net_rx": 0, "net_tx": 0, "sampled_at": null, "running": false,
            }))
            .into_response(),
            Ok(None) => error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("agent {name} not found"),
            ),
            Err(e) => store_error(e),
        },
        Err(e) => store_error(e),
    }
}

/// Agent calls that only need the agent's chunk: tools, reads, events, status.
/// A lowercase name of letters, digits and hyphens, as agent names are: safe as a path segment.
pub(crate) fn plain_name(n: &str) -> bool {
    !n.is_empty()
        && n.len() <= 63
        && n.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

pub(crate) async fn agent_call(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(params): Path<Vec<(String, String)>>,
    req: Request,
) -> Response {
    let Some(name) = params
        .iter()
        .find(|(k, _)| k == "name")
        .map(|(_, v)| v.clone())
    else {
        return error(StatusCode::NOT_FOUND, "not_found", "no agent");
    };
    // The path is forwarded as is: a decoded `..` must never reach the chunk.
    let tool = params
        .iter()
        .find(|(k, _)| k == "tool")
        .map(|(_, v)| v.as_str());
    let port_ok = params
        .iter()
        .all(|(k, v)| k != "port" || v.parse::<u16>().is_ok_and(|p| p > 0));
    if !proxy_path_ok(req.uri().path()) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_path",
            "the path may not climb with `..`",
        );
    }
    if !plain_name(&name) || tool.is_some_and(|t| !basera_core::gateway::valid_tool(t)) || !port_ok
    {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_name",
            "bad agent or tool name",
        );
    }
    // The agent itself, which the store can answer for while its chunk can't.
    let reads_agent = req.method() == Method::GET
        && req
            .uri()
            .path()
            .strip_prefix(AGENTS)
            .and_then(|rest| rest.strip_prefix('/'))
            == Some(name.as_str());
    let route = match live_route(&r, &p, &name).await {
        Ok(route) => route,
        // A read never wakes an agent: the store answers for it.
        Err(resp) if resp.status() == StatusCode::NOT_FOUND && reads_agent => {
            return last_known(&r, &p, &name).await.unwrap_or(*resp);
        }
        Err(resp) if resp.status() == StatusCode::NOT_FOUND => {
            match wake_for_call(&r, &p, &name).await {
                Ok(route) => route,
                Err(resp) => return resp,
            }
        }
        Err(resp) if reads_agent => {
            return last_known(&r, &p, &name).await.unwrap_or(*resp);
        }
        Err(resp) => return *resp,
    };
    let port_call = params.iter().any(|(k, _)| k == "port");
    if forward::is_upgrade(req.headers()) {
        let to = forward::Dest {
            resend_fenced: !port_call,
            ..(&route).into()
        };
        let sent = std::time::Instant::now();
        let resp = forward::upgrade(&r, to, &p, req).await;
        // An upgrade can't be resent, but the next attempt must not reuse a stale route.
        if resp.status() == StatusCode::MISDIRECTED_REQUEST {
            r.forget(&p.tenant, &name);
        }
        return crate::metrics::proxied(resp, sent);
    }
    let (parts, body) = req.into_parts();
    let pq = parts
        .uri
        .path_and_query()
        .map(|x| x.as_str())
        .unwrap_or("/")
        .to_owned();
    let length = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok());
    // A chunk caps every body but raw files' and ports' at what it buffers, and answers more
    // by closing mid-upload, which would read as the chunk being down.
    if !streams(parts.uri.path()) && length.is_some_and(|n| n > MAX_OBJECT) {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_large",
            format!("request bodies are capped at {} MiB", MAX_OBJECT >> 20),
        );
    }
    // Bodies stream on the first attempt; a 421 retry needs them again, so keep small ones.
    let small = length.is_some_and(|n| n <= 1 << 20);
    let (first, again) = if small {
        match axum::body::to_bytes(body, 1 << 20).await {
            Ok(b) => (forward::Payload::Bytes(b.clone()), Some(b)),
            Err(e) => return error(StatusCode::BAD_REQUEST, "invalid_body", e.to_string()),
        }
    } else {
        (forward::Payload::stream(body), None)
    };
    let mut to = forward::Dest::from(&route);
    // A read the store can answer doesn't wait for a restarting chunk, fenced or not.
    to.retry = !reads_agent;
    to.resend_fenced = !port_call && !reads_agent;
    let sent = std::time::Instant::now();
    let resp =
        match forward::send(&r, to, &p, parts.method.clone(), &pq, &parts.headers, first).await {
            // Up but not serving yet (a fenced chunk, a runtime still starting).
            Ok(resp) if reads_agent && resp.status() == StatusCode::SERVICE_UNAVAILABLE => {
                return last_known(&r, &p, &name).await.unwrap_or(resp);
            }
            Ok(resp) => resp,
            Err(e) if reads_agent => {
                return match last_known(&r, &p, &name).await {
                    Some(resp) => resp,
                    None => chunk_unavailable(&route.endpoint, e),
                };
            }
            Err(e) => return chunk_unavailable(&route.endpoint, e),
        };
    let misdirected = resp.status() == StatusCode::MISDIRECTED_REQUEST;
    // A copy asleep where a cached route points may be one the cluster has moved on from, but only
    // a refusal before anything ran may go elsewhere. An agent's own server answers port calls.
    let refused = resp.status() == StatusCode::CONFLICT
        && !port_call
        && resp.headers().contains_key(basera_core::cluster::NOT_RUN);
    if !misdirected && !refused {
        return crate::metrics::proxied(resp, sent);
    }
    // The route may be stale. Ask the store once.
    r.forget(&p.tenant, &name);
    let fresh = match live_route(&r, &p, &name).await {
        Ok(f) => f,
        Err(e) if e.status() == StatusCode::NOT_FOUND && reads_agent => {
            return last_known(&r, &p, &name).await.unwrap_or(*e);
        }
        // Its chunk let it go (asleep with no chunk): wake it, as a first call would.
        Err(e) if e.status() == StatusCode::NOT_FOUND => match wake_for_call(&r, &p, &name).await {
            Ok(f) => f,
            Err(resp) => return resp,
        },
        Err(e) => return *e,
    };
    if fresh.chunk_id == route.chunk_id && fresh.epoch == route.epoch && fresh.uid == route.uid {
        if !misdirected {
            return crate::metrics::proxied(resp, sent);
        }
        return error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("agent {name} not found"),
        );
    }
    let Some(body) = again else {
        // A streamed body is gone; the route is fixed now, so a retry lands right.
        let mut resp = error(
            StatusCode::SERVICE_UNAVAILABLE,
            "agent_moved",
            format!("agent {name} moved; retry"),
        );
        resp.headers_mut()
            .insert(header::RETRY_AFTER, header::HeaderValue::from_static("0"));
        return resp;
    };
    let sent = std::time::Instant::now();
    match forward::send(
        &r,
        (&fresh).into(),
        &p,
        parts.method,
        &pq,
        &parts.headers,
        body,
    )
    .await
    {
        Ok(resp) => crate::metrics::proxied(resp, sent),
        Err(e) => chunk_unavailable(&fresh.endpoint, e),
    }
}

/// `DELETE agents/{name}`: on the chunk its row names, then from the store. A chunk that is gone
/// (lease lapsed) can't be asked, so its agent's row is removed anyway.
async fn delete_agent(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let row = match r.store().agent(&p.tenant, &name).await {
        Ok(Some(row)) => row,
        Ok(None) => {
            return error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("agent {name} not found"),
            );
        }
        Err(e) => return store_error(e),
    };
    let live = row
        .chunk_id
        .as_deref()
        .and_then(|id| r.chunk(id))
        .filter(|c| c.live(chrono::Utc::now()));
    let mut answer = None;
    if let Some(chunk) = &live {
        let path = format!("{AGENTS}/{name}");
        let resp = match forward::send(
            &r,
            forward::Dest {
                retry: true,
                ..chunk.into()
            },
            &p,
            Method::DELETE,
            &path,
            &headers,
            "",
        )
        .await
        {
            Ok(resp) => resp,
            Err(e) => return chunk_unavailable(&chunk.endpoint, e),
        };
        let gone = resp.status().is_success()
            || resp.status() == StatusCode::NOT_FOUND
            || resp.status() == StatusCode::MISDIRECTED_REQUEST;
        if !gone {
            return resp;
        }
        if resp.status().is_success() {
            answer = Some(resp);
        }
    }
    if let Err(e) = r.store().delete_agent(&p.tenant, &name).await {
        return store_error(e);
    }
    crate::named::forget(&r, &p.tenant, &row.uid).await;
    if let (Some(snap), Some(store)) = (row.snapshot_ref.clone(), r.config().snapshots.clone()) {
        tokio::spawn(async move {
            let gone = basera_snapshot::SnapshotRef(snap);
            if let Err(e) = store.delete(&gone).await {
                tracing::warn!(snapshot = %gone.0, error = %e, "could not delete a deleted agent's snapshot");
            }
        });
    }
    if let (Some(chunk), true) = (&live, row.phase.holds_room()) {
        r.add_pending(&chunk.id, row.need.negated());
    }
    r.forget(&p.tenant, &name);
    answer.unwrap_or_else(|| Json(json!({"deleted": true})).into_response())
}

/// An agent as the store records it. One whose chunk is out of reach says so, and since when,
/// in a `ChunkReachable` condition: its status is the last the cluster heard.
fn stored_agent(p: &Principal, a: AgentRow, unreachable: Option<DateTime<Utc>>) -> Value {
    let mut status =
        json!({"phase": a.phase.as_str(), "chunk": a.chunk_id, "reason": status_reason(&a)});
    if let Some(since) = unreachable {
        status["conditions"] = json!([{
            "type": "ChunkReachable",
            "status": "False",
            "reason": "ChunkUnavailable",
            "message": format!(
                "chunk {} is not answering; this status is the cluster's last record",
                a.chunk_id.as_deref().unwrap_or("")
            ),
            "lastTransitionTime": since.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        }]);
    }
    crate::shared::reveal(
        p,
        json!({
            "apiVersion": "basera.dev/v1alpha1",
            "kind": "Agent",
            "metadata": {"name": a.name, "uid": a.uid, "tenant": a.tenant},
            "spec": a.spec,
            "status": status,
        }),
    )
}

/// `GET agents/{name}` when its chunk can't answer: the stored agent, marked as such. One whose
/// chunk is out of reach gets a resourceVersion that matches nothing, so writing it back as read
/// fails instead of dropping what only the chunk knows (labels, for one).
async fn last_known(r: &Router, p: &Principal, name: &str) -> Option<Response> {
    let row = r.store().agent(&p.tenant, name).await.ok()??;
    let now = Utc::now();
    let since = row
        .chunk_id
        .as_deref()
        .map(|c| r.unreachable_since(c, now).unwrap_or(now));
    r.count_stale_read();
    let mut v = stored_agent(p, row, since);
    if since.is_some() {
        v["metadata"]["resourceVersion"] = json!("0");
    }
    Some(Json(v).into_response())
}

/// Whether an agent written back is one read while its chunk was unreachable.
fn read_while_unreachable(v: &Value) -> bool {
    v["status"]["conditions"].as_array().is_some_and(|cs| {
        cs.iter()
            .any(|c| c["type"] == "ChunkReachable" && c["status"] == "False")
    })
}

/// `GET agents`: this tenant's agents, from the store. A Running agent whose sandbox exited on
/// its chunk lists as its chunk reports it: Failed, until it restarts.
async fn list_agents(State(r): State<Router>, Extension(p): Extension<Principal>) -> Response {
    match r.store().agents(&p.tenant).await {
        Ok(rows) => {
            let now = Utc::now();
            let failed = chunk_failures(&r, &p, &rows, now).await;
            let items: Vec<Value> = rows
                .into_iter()
                .map(|a| {
                    let since = a
                        .chunk_id
                        .as_deref()
                        .and_then(|c| r.unreachable_since(c, now));
                    let crashed = match (&a.chunk_id, a.phase) {
                        (Some(c), Phase::Running) => {
                            failed.get(&(c.clone(), a.name.clone(), a.uid.clone()))
                        }
                        _ => None,
                    }
                    .cloned();
                    let mut v = stored_agent(&p, a, since);
                    if let Some(message) = crashed {
                        v["status"]["phase"] = json!(Phase::Failed.as_str());
                        v["status"]["reason"] = json!(message);
                        v["status"]["message"] = json!(message);
                    }
                    v
                })
                .collect();
            Json(json!({"apiVersion": "basera.dev/v1alpha1", "kind": "AgentList", "items": items}))
                .into_response()
        }
        Err(e) => store_error(e),
    }
}

/// (chunk, name, uid) → the chunk's message for this tenant's agents that are Running in the
/// store but Failed on their chunk. Only the router writes the store, so a sandbox that exited
/// shows only here; a chunk that doesn't answer in time adds nothing.
async fn chunk_failures(
    r: &Router,
    p: &Principal,
    rows: &[AgentRow],
    now: DateTime<Utc>,
) -> std::collections::HashMap<(String, String, String), String> {
    let mut ids: Vec<&str> = rows
        .iter()
        .filter(|a| a.phase == Phase::Running)
        .filter_map(|a| a.chunk_id.as_deref())
        .filter(|c| r.unreachable_since(c, now).is_none())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let asks = ids
        .into_iter()
        .filter_map(|id| r.chunk(id))
        .map(|c| async move {
            let read = async {
                let none = HeaderMap::new();
                let resp = forward::send(r, (&c).into(), p, Method::GET, AGENTS, &none, "")
                    .await
                    .ok()
                    .filter(|resp| resp.status().is_success())?;
                let b = axum::body::to_bytes(resp.into_body(), 64 << 20)
                    .await
                    .ok()?;
                serde_json::from_slice::<Value>(&b).ok()
            };
            let Ok(Some(v)) = tokio::time::timeout(LIST_FROM_CHUNK, read).await else {
                return Vec::new();
            };
            v["items"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|a| a["status"]["phase"] == Phase::Failed.as_str())
                .filter_map(|a| {
                    let name = a["metadata"]["name"].as_str()?;
                    let uid = a["metadata"]["labels"][basera_core::cluster::UID_LABEL].as_str()?;
                    let message = a["status"]["message"].as_str().unwrap_or("failed");
                    Some((
                        (c.id.clone(), name.to_owned(), uid.to_owned()),
                        message.to_owned(),
                    ))
                })
                .collect()
        });
    futures_util::future::join_all(asks)
        .await
        .into_iter()
        .flatten()
        .collect()
}

/// How long a listing waits on each chunk before showing its agents as the store has them.
const LIST_FROM_CHUNK: std::time::Duration = std::time::Duration::from_secs(2);

/// `15m`, `90s`, `2h`: a duration as flags and configuration write it.
fn human(d: std::time::Duration) -> String {
    let s = d.as_secs();
    match s {
        _ if s >= 3600 && s.is_multiple_of(3600) => format!("{}h", s / 3600),
        _ if s >= 60 && s.is_multiple_of(60) => format!("{}m", s / 60),
        _ => format!("{s}s"),
    }
}

/// Why an agent is in its phase, for `status.reason`.
fn status_reason(a: &AgentRow) -> Option<String> {
    match (a.phase, &a.chunk_id) {
        (Phase::Lost, Some(c)) => Some(format!(
            "chunk {c} lost since {}",
            a.phase_since
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        )),
        _ => a.failure_reason.clone(),
    }
}

// A small xorshift for picking candidates; placement needs spread, not cryptographic randomness.
pub(crate) fn seed() -> u64 {
    let mut b = [0u8; 8];
    let _ = getrandom::fill(&mut b);
    u64::from_le_bytes(b) | 1
}

pub(crate) fn next(s: &mut u64) -> usize {
    *s ^= *s << 13;
    *s ^= *s >> 7;
    *s ^= *s << 17;
    *s as usize
}

/// `GET /apis`: the kinds a chunk serves, which every chunk shares.
async fn discovery(
    State(r): State<Router>,
    Extension(p): Extension<Principal>,
    headers: HeaderMap,
) -> Response {
    let now = chrono::Utc::now();
    let mut last = None;
    // A chunk that just stopped keeps a live lease until it lapses: ask the next one.
    for c in r
        .chunks()
        .into_iter()
        .filter(|c| c.live(now) && r.pool_holds(&c.pool, &p.tenant))
    {
        match forward::send(&r, (&c).into(), &p, Method::GET, "/apis", &headers, "").await {
            Ok(resp) => return resp,
            Err(e) => last = Some(chunk_unavailable(&c.endpoint, e)),
        }
    }
    last.unwrap_or_else(|| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "no_chunks",
            "no chunk is available",
        )
    })
}

/// The answer for an agent no chunk serves: Lost waits for its chunk (503, worth retrying),
/// Failed won't run until deleted or its chunk comes back (409). `None` for any other phase.
pub(crate) fn unreachable(r: &Router, row: &AgentRow) -> Option<Response> {
    let name = &row.name;
    let chunk = row.chunk_id.as_deref().unwrap_or("?");
    match row.phase {
        Phase::Lost => {
            let since = row
                .phase_since
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let after = human(r.config().move_after);
            let then = if row.snapshot_ref.is_some() {
                format!("wakes elsewhere from its last backup {after} after it was lost")
            } else {
                format!("fails {after} after it was lost, having no backup")
            };
            let mut resp = (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "code": "agent_lost",
                    "message": format!(
                        "agent {name}'s chunk {chunk} has been unreachable since {since}; the \
                         agent continues there if the chunk comes back, or {then}"
                    ),
                    "details": [{"chunk": chunk, "lost_since": since}],
                })),
            )
                .into_response();
            resp.headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("30"));
            Some(resp)
        }
        Phase::Failed => {
            let why = row.failure_reason.as_deref().unwrap_or("failed");
            let back = match &row.chunk_id {
                Some(c) => format!("; it comes back if chunk {c} does"),
                None => String::new(),
            };
            Some(error(
                StatusCode::CONFLICT,
                "agent_failed",
                format!("agent {name} failed ({why}): delete and recreate it{back}"),
            ))
        }
        _ => None,
    }
}

/// A call for an agent with no chunk: one the cluster suspended when its chunk was lost. It
/// wakes on a chunk with room, unless its class says `wakeOnCall: false`.
#[allow(clippy::result_large_err)]
pub(crate) async fn wake_for_call(
    r: &Router,
    p: &Principal,
    name: &str,
) -> Result<AgentRoute, Response> {
    let row = match r.store().agent(&p.tenant, name).await {
        Ok(Some(row)) => row,
        Ok(None) => {
            return Err(error(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("agent {name} not found"),
            ));
        }
        Err(e) => return Err(store_error(e)),
    };
    if let Some(resp) = unreachable(r, &row) {
        return Err(resp);
    }
    if row.phase != Phase::Suspended || row.chunk_id.is_some() {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "chunk_unavailable",
            format!("agent {name} is not reachable right now"),
        ));
    }
    let class = class_of(r, &p.tenant, &json!({"spec": row.spec}))
        .await
        .map_err(store_error)?;
    if row.spec["state"] == "Frozen" {
        return Err(error(
            StatusCode::CONFLICT,
            "agent_suspended",
            format!("agent {name} is frozen by its owner; set spec.state to Running"),
        ));
    }
    if class
        .as_ref()
        .and_then(|c| c["spec"]["wakeOnCall"].as_bool())
        == Some(false)
    {
        return Err(error(
            StatusCode::CONFLICT,
            "agent_suspended",
            format!("agent {name} is suspended and its class does not wake on calls"),
        ));
    }
    let req = crate::plugins::request(
        crate::plugins::Action::Start,
        &p.tenant,
        name,
        &row.spec,
        row.need.clone(),
    );
    r.admit(&req).await?;
    crate::wake::move_and_start(r, p, row, None, &HeaderMap::new())
        .await
        .map(|(route, _)| route)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_display_is_checked_before_placement() {
        let agent = |spec: Value| json!({ "spec": spec });
        let class = json!({"spec": {"runtimeClass": "gvisor", "display": {}, "resources": {"memory": "256Mi"}}});
        assert_eq!(display_refused(&agent(json!({"class": "c"})), None), None);
        assert!(display_refused(&agent(json!({"display": {"width": 1}})), None).is_some());
        assert!(display_refused(&agent(json!({"display": {"depth": 24}})), None).is_some());
        assert!(
            display_refused(&agent(json!({"class": "c"})), Some(&class))
                .is_some_and(|w| w.contains("512 MiB")),
            "the class's display and memory"
        );
        assert_eq!(
            display_refused(
                &agent(json!({"class": "c", "resources": {"memory": "1Gi"}})),
                Some(&class)
            ),
            None,
            "its own memory"
        );
    }
}
