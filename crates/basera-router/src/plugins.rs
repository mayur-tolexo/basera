//! Plugins: what adopters plug into a cluster without forking it (RFC-0004 extension points).
//! Every hook declares a timeout, a fail mode and a cache TTL, and speaks a versioned protocol.
//! Built-ins are compiled in; a plugin costs a call only where it is configured, and nothing
//! pluggable runs on a tool call except the authenticator, which answers from cache.

use basera_cluster::Need;
use basera_core::audit::Principal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The protocol every out-of-process hook speaks; an answer in another is refused.
pub const PROTOCOL: &str = "basera.dev/v1";

/// What a hook's failure (timeout, error, refused answer) means.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum FailMode {
    /// Treat it as allowed.
    Open,
    /// Treat it as denied.
    Closed,
}

#[derive(Debug, Clone, Copy)]
pub struct HookConfig {
    pub timeout: Duration,
    pub fail_mode: FailMode,
    /// How long an answer is reused for the same question; zero never reuses.
    pub cache_ttl: Duration,
}

#[derive(Debug, thiserror::Error)]
pub enum PluginError {
    #[error("{0}")]
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Deny { reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    /// A new agent.
    Create,
    /// An agent about to run: created running, resumed or woken.
    Start,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AdmissionRequest {
    pub action: Action,
    pub tenant: String,
    pub name: String,
    pub class: Option<String>,
    pub need: Need,
    pub spec: Value,
}

/// Decides whether a lifecycle change may happen. Lifecycle only, never on a tool call.
#[async_trait::async_trait]
pub trait Admission: Send + Sync + std::fmt::Debug {
    /// The actions it judges; others pass without a call.
    fn actions(&self) -> &[Action];
    async fn admit(&self, req: &AdmissionRequest) -> Result<Decision, PluginError>;
}

/// What a router loads from its plugins file.
#[derive(Debug, Clone, Default)]
pub struct Plugins {
    pub admission: Vec<Arc<dyn Admission>>,
    /// Tried in order for tokens that aren't Basera's own.
    pub auth: Vec<Arc<dyn Authenticator>>,
    /// Unset: `pack` for pools that scale, `spread` for the rest.
    pub placement: Option<crate::place::Strategy>,
}

/// Answers reused for `ttl`, keyed by the whole question.
#[derive(Debug, Default)]
struct Cache(Mutex<HashMap<String, (Decision, Instant)>>);

impl Cache {
    fn get(&self, key: &str, ttl: Duration) -> Option<Decision> {
        let m = self.0.lock().ok()?;
        m.get(key)
            .filter(|(_, at)| at.elapsed() < ttl)
            .map(|(d, _)| d.clone())
    }

    fn put(&self, key: String, d: Decision) {
        if let Ok(mut m) = self.0.lock() {
            if m.len() > 10_000 {
                m.clear();
            }
            m.insert(key, (d, Instant::now()));
        }
    }
}

/// An admission webhook: POST `{apiVersion, kind: "AdmissionReview", request}`, answered with
/// `{apiVersion, kind, response: {allowed, reason}}`.
#[derive(Debug)]
pub struct WebhookAdmission {
    url: String,
    hook: HookConfig,
    actions: Vec<Action>,
    http: reqwest::Client,
    cache: Cache,
}

impl WebhookAdmission {
    /// `actions` empty judges every action.
    pub fn new(url: &str, hook: HookConfig, actions: Vec<Action>) -> Result<Self, String> {
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(hook.timeout)
            .build()
            .map_err(|e| e.to_string())?;
        let actions = if actions.is_empty() {
            vec![Action::Create, Action::Start]
        } else {
            actions
        };
        Ok(Self {
            url: url.to_owned(),
            hook,
            actions,
            http,
            cache: Cache::default(),
        })
    }

    async fn ask(&self, req: &AdmissionRequest) -> Result<Decision, PluginError> {
        let fail = |m: String| PluginError::Failed(format!("admission webhook: {m}"));
        let body = json!({"apiVersion": PROTOCOL, "kind": "AdmissionReview", "request": req});
        let call = self.http.post(&self.url).json(&body).send();
        let resp = tokio::time::timeout(self.hook.timeout, call)
            .await
            .map_err(|_| fail("timed out".into()))?
            .map_err(|e| fail(e.without_url().to_string()))?;
        if !resp.status().is_success() {
            return Err(fail(resp.status().to_string()));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| fail(e.without_url().to_string()))?;
        if v["apiVersion"] != PROTOCOL {
            return Err(fail(format!("unknown protocol {}", v["apiVersion"])));
        }
        Ok(match v["response"]["allowed"].as_bool() {
            Some(true) => Decision::Allow,
            Some(false) => Decision::Deny {
                reason: v["response"]["reason"]
                    .as_str()
                    .unwrap_or("denied by an admission webhook")
                    .to_owned(),
            },
            None => return Err(fail("no response.allowed".into())),
        })
    }
}

#[async_trait::async_trait]
impl Admission for WebhookAdmission {
    fn actions(&self) -> &[Action] {
        &self.actions
    }

    async fn admit(&self, req: &AdmissionRequest) -> Result<Decision, PluginError> {
        let key = serde_json::to_string(req).unwrap_or_default();
        if !self.hook.cache_ttl.is_zero()
            && let Some(d) = self.cache.get(&key, self.hook.cache_ttl)
        {
            return Ok(d);
        }
        let d = match self.ask(req).await {
            Ok(d) => d,
            Err(e) => match self.hook.fail_mode {
                FailMode::Open => {
                    tracing::warn!(error = %e, "admission webhook failed; allowing (fail open)");
                    return Ok(Decision::Allow);
                }
                FailMode::Closed => {
                    tracing::warn!(error = %e, "admission webhook failed; denying (fail closed)");
                    return Ok(Decision::Deny {
                        reason: "an admission check is unavailable".into(),
                    });
                }
            },
        };
        if !self.hook.cache_ttl.is_zero() {
            self.cache.put(key, d.clone());
        }
        Ok(d)
    }
}

// Errors are responses ready to send; boxing them would only add noise.
#[allow(clippy::result_large_err)]
impl crate::state::Router {
    /// Runs the built-in quota check, then every configured hook that judges `req.action`.
    /// `Err` is the response to send: a denial, or the store being unavailable.
    pub(crate) async fn admit(
        &self,
        req: &AdmissionRequest,
    ) -> Result<(), axum::response::Response> {
        use crate::api::{error, store_error};
        use axum::http::StatusCode;
        let deny = |reason: String| error(StatusCode::FORBIDDEN, "admission_denied", reason);
        if let Some(q) = self
            .store()
            .shared_object("basera.dev/v1alpha1/quotas", &req.tenant, "default")
            .await
            .map_err(store_error)?
        {
            let max = |f: &str| q.body["spec"][f].as_i64();
            let (agents, running) = self
                .store()
                .tenant_counts(&req.tenant)
                .await
                .map_err(store_error)?;
            if req.action == Action::Create
                && let Some(m) = max("maxAgents")
                && agents >= m
            {
                return Err(deny(format!(
                    "tenant {} is at its quota of {m} agents",
                    req.tenant
                )));
            }
            let starts = req.action == Action::Start
                || (req.action == Action::Create
                    && !matches!(req.spec["state"].as_str(), Some("Suspended" | "Frozen")));
            if starts
                && let Some(m) = max("maxRunning")
                && running >= m
            {
                return Err(deny(format!(
                    "tenant {} is at its quota of {m} running agents",
                    req.tenant
                )));
            }
            let limits = q.body["spec"]["maxAccelerators"].as_object();
            if starts
                && !req.need.devices.is_empty()
                && let Some(limits) = limits
            {
                let held = self
                    .store()
                    .tenant_devices(&req.tenant)
                    .await
                    .map_err(store_error)?;
                for (class, n) in &req.need.devices {
                    if let Some(m) = limits.get(class).and_then(|m| m.as_i64())
                        && held.get(class).copied().unwrap_or(0) + n > m
                    {
                        return Err(deny(format!(
                            "tenant {} is at its quota of {m} {class}",
                            req.tenant
                        )));
                    }
                }
            }
        }
        let starts = req.action == Action::Start
            || (req.action == Action::Create
                && !matches!(req.spec["state"].as_str(), Some("Suspended" | "Frozen")));
        let as_start = AdmissionRequest {
            action: Action::Start,
            ..req.clone()
        };
        for a in &self.config().plugins.admission {
            // A create that runs at once is also a start, for hooks that judge only starts.
            let ask = if a.actions().contains(&req.action) {
                req
            } else if starts && a.actions().contains(&Action::Start) {
                &as_start
            } else {
                continue;
            };
            match a.admit(ask).await {
                Ok(Decision::Allow) => {}
                Ok(Decision::Deny { reason }) => return Err(deny(reason)),
                Err(e) => return Err(deny(e.to_string())),
            }
        }
        Ok(())
    }
}

/// The admission question for agent `name` of `p`'s tenant, from its object or row spec.
pub(crate) fn request(
    action: Action,
    tenant: &str,
    name: &str,
    spec: &Value,
    need: Need,
) -> AdmissionRequest {
    AdmissionRequest {
        action,
        tenant: tenant.to_owned(),
        name: name.to_owned(),
        class: spec["class"].as_str().map(str::to_owned),
        need,
        spec: spec.clone(),
    }
}

/// A caller an authenticator recognised, and how long that may be reused.
#[derive(Debug, Clone)]
pub struct Authenticated {
    pub principal: crate::state::Principal,
    /// Until the credential expires, if it says; the router never caches past it.
    pub valid_for: Option<Duration>,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum AuthFailure {
    /// A token of this kind, and wrong: 401.
    #[error("{0}")]
    Invalid(String),
    /// Can't tell right now: 503, unless a cached verification still holds.
    #[error("{0}")]
    Unavailable(String),
}

/// Recognises callers. Runs only when a token isn't cached.
#[async_trait::async_trait]
pub trait Authenticator: Send + Sync + std::fmt::Debug {
    /// `Ok(None)`: not a token this authenticator handles; the next one is asked.
    async fn authenticate(&self, token: &str) -> Result<Option<Authenticated>, AuthFailure>;
}

#[derive(Debug, Clone)]
pub struct OidcConfig {
    pub issuer: String,
    pub audience: String,
    pub jwks_url: String,
    /// The claim naming the caller's tenant.
    pub tenant_claim: String,
    /// A platform admin carries `admin_value` in `admin_claim` (a string or a list).
    pub admin_claim: Option<String>,
    pub admin_value: Option<String>,
    /// Claims copied into the principal's `extra`, so audit events carry them.
    pub audit_claims: Vec<String>,
}

/// A claim as an audit detail: strings as they are, lists of strings joined with commas,
/// numbers and booleans as text; anything else is left out.
fn claim_text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(_) | Value::Bool(_) => Some(v.to_string()),
        Value::Array(a) => a
            .iter()
            .map(|x| x.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
            .map(|v| v.join(",")),
        _ => None,
    }
}

type Keys = HashMap<String, (jsonwebtoken::DecodingKey, jsonwebtoken::Algorithm)>;

/// OIDC and JWT bearer tokens, verified locally against the issuer's JWKS (RSA or EC keys only;
/// `none` and shared-secret algorithms are refused). Unknown key ids refetch the JWKS, at most
/// once a second.
pub struct OidcAuth {
    cfg: OidcConfig,
    http: reqwest::Client,
    keys: tokio::sync::RwLock<Keys>,
    /// When the JWKS was last fetched: unknown key ids refetch it at most once a second.
    fetched: Mutex<Option<Instant>>,
}

impl std::fmt::Debug for OidcAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcAuth")
            .field("issuer", &self.cfg.issuer)
            .finish_non_exhaustive()
    }
}

const ASYMMETRIC: &[jsonwebtoken::Algorithm] = &[
    jsonwebtoken::Algorithm::RS256,
    jsonwebtoken::Algorithm::RS384,
    jsonwebtoken::Algorithm::RS512,
    jsonwebtoken::Algorithm::PS256,
    jsonwebtoken::Algorithm::PS384,
    jsonwebtoken::Algorithm::PS512,
    jsonwebtoken::Algorithm::ES256,
    jsonwebtoken::Algorithm::ES384,
];

impl OidcAuth {
    pub fn new(cfg: OidcConfig) -> Result<Self, String> {
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            cfg,
            http,
            keys: tokio::sync::RwLock::new(HashMap::new()),
            fetched: Mutex::new(None),
        })
    }

    async fn refresh(&self) -> Result<(), AuthFailure> {
        {
            let Ok(mut at) = self.fetched.lock() else {
                return Ok(());
            };
            if at.is_some_and(|t| t.elapsed() < Duration::from_secs(1)) {
                return Ok(());
            }
            *at = Some(Instant::now());
        }
        // Fetched without holding the keys: checks with known keys never wait on the network.
        let unavailable = |m: String| AuthFailure::Unavailable(format!("jwks: {m}"));
        let resp = self
            .http
            .get(&self.cfg.jwks_url)
            .send()
            .await
            .map_err(|e| unavailable(e.without_url().to_string()))?;
        let set: jsonwebtoken::jwk::JwkSet = resp
            .json()
            .await
            .map_err(|e| unavailable(e.without_url().to_string()))?;
        let mut fresh = HashMap::new();
        for k in set.keys {
            let Some(kid) = k.common.key_id.clone() else {
                continue;
            };
            let alg = match (&k.algorithm, k.common.key_algorithm) {
                (jsonwebtoken::jwk::AlgorithmParameters::RSA(_), Some(a))
                | (jsonwebtoken::jwk::AlgorithmParameters::EllipticCurve(_), Some(a)) => {
                    jsonwebtoken::Algorithm::from_str_lossy(a)
                }
                (jsonwebtoken::jwk::AlgorithmParameters::RSA(_), None) => {
                    Some(jsonwebtoken::Algorithm::RS256)
                }
                (jsonwebtoken::jwk::AlgorithmParameters::EllipticCurve(_), None) => {
                    Some(jsonwebtoken::Algorithm::ES256)
                }
                _ => None,
            };
            let Some(alg) = alg.filter(|a| ASYMMETRIC.contains(a)) else {
                continue;
            };
            if let Ok(key) = jsonwebtoken::DecodingKey::from_jwk(&k) {
                fresh.insert(kid, (key, alg));
            }
        }
        // Keys the issuer dropped stop being trusted here too.
        *self.keys.write().await = fresh;
        Ok(())
    }

    /// The issuer a token claims, read without verifying it: only to pick the authenticator.
    fn claimed_issuer(token: &str) -> Option<String> {
        use base64::Engine;
        let payload = token.split('.').nth(1)?;
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload)
            .ok()?;
        let v: Value = serde_json::from_slice(&bytes).ok()?;
        v["iss"].as_str().map(str::to_owned)
    }

    async fn key(
        &self,
        kid: &str,
    ) -> Result<Option<(jsonwebtoken::DecodingKey, jsonwebtoken::Algorithm)>, AuthFailure> {
        if let Some(k) = self.keys.read().await.get(kid) {
            return Ok(Some(k.clone()));
        }
        self.refresh().await?;
        Ok(self.keys.read().await.get(kid).cloned())
    }
}

/// Maps a JWK `alg` to an algorithm, ignoring ones jsonwebtoken doesn't know.
trait AlgorithmExt: Sized {
    fn from_str_lossy(a: jsonwebtoken::jwk::KeyAlgorithm) -> Option<Self>;
}

impl AlgorithmExt for jsonwebtoken::Algorithm {
    fn from_str_lossy(a: jsonwebtoken::jwk::KeyAlgorithm) -> Option<Self> {
        a.to_string().parse().ok()
    }
}

fn claim_has(v: &Value, want: &str) -> bool {
    match v {
        Value::String(s) => s == want,
        Value::Array(a) => a.iter().any(|x| x.as_str() == Some(want)),
        _ => false,
    }
}

#[async_trait::async_trait]
impl Authenticator for OidcAuth {
    async fn authenticate(&self, token: &str) -> Result<Option<Authenticated>, AuthFailure> {
        // Only JWTs from this issuer; anything else is for the next authenticator.
        if token.split('.').count() != 3
            || Self::claimed_issuer(token).as_deref() != Some(self.cfg.issuer.as_str())
        {
            return Ok(None);
        }
        let invalid = |m: &str| AuthFailure::Invalid(format!("jwt: {m}"));
        let header = jsonwebtoken::decode_header(token).map_err(|e| invalid(&e.to_string()))?;
        if !ASYMMETRIC.contains(&header.alg) {
            return Err(invalid("algorithm not allowed"));
        }
        let kid = header.kid.ok_or_else(|| invalid("no key id"))?;
        let (key, alg) = self
            .key(&kid)
            .await?
            .ok_or_else(|| invalid("unknown key id"))?;
        if alg != header.alg {
            return Err(invalid("algorithm does not match the key"));
        }
        let mut v = jsonwebtoken::Validation::new(alg);
        v.set_issuer(&[&self.cfg.issuer]);
        v.set_audience(&[&self.cfg.audience]);
        v.set_required_spec_claims(&["exp", "iss", "aud"]);
        v.validate_nbf = true;
        v.leeway = 30;
        let data =
            jsonwebtoken::decode::<Value>(token, &key, &v).map_err(|e| invalid(&e.to_string()))?;
        let c = data.claims;
        let tenant = c[&self.cfg.tenant_claim]
            .as_str()
            .filter(|t| !t.is_empty())
            .ok_or_else(|| invalid("no tenant claim"))?
            .to_owned();
        let admin = match (&self.cfg.admin_claim, &self.cfg.admin_value) {
            (Some(claim), Some(want)) => claim_has(&c[claim], want),
            _ => false,
        };
        // Inside the leeway past `exp` it is accepted once, never cached.
        let left = c["exp"]
            .as_i64()
            .map(|e| e - jsonwebtoken::get_current_timestamp() as i64)
            .map(|s| Duration::from_secs(s.max(0) as u64));
        Ok(Some(Authenticated {
            principal: crate::state::Principal {
                name: Principal::named(&format!("oidc:{}", c["sub"].as_str().unwrap_or("unknown")))
                    .with_extra(
                        self.cfg
                            .audit_claims
                            .iter()
                            .filter_map(|k| claim_text(&c[k]).map(|v| (k, v))),
                    )
                    .encode(),
                tenant,
                platform_admin: admin,
            },
            valid_for: left,
        }))
    }
}

/// A verify webhook: POST `{apiVersion, kind: "TokenReview", request: {token}}`, answered with
/// `{apiVersion, kind, response: {authenticated, tenant, name, platformAdmin, extra?}}`, where
/// `extra` (string to string) reaches the principal's audit details. Fail closed
/// answers 503; fail open passes the token on (and, if nothing else knows it, 401).
#[derive(Debug)]
pub struct WebhookAuth {
    url: String,
    hook: HookConfig,
    http: reqwest::Client,
}

impl WebhookAuth {
    pub fn new(url: &str, hook: HookConfig) -> Result<Self, String> {
        // ring has no post-quantum key exchange yet; moving providers is a change of its own.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(hook.timeout)
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            url: url.to_owned(),
            hook,
            http,
        })
    }

    async fn ask(&self, token: &str) -> Result<Value, String> {
        let body =
            json!({"apiVersion": PROTOCOL, "kind": "TokenReview", "request": {"token": token}});
        let call = self.http.post(&self.url).json(&body).send();
        let resp = tokio::time::timeout(self.hook.timeout, call)
            .await
            .map_err(|_| "timed out".to_owned())?
            .map_err(|e| e.without_url().to_string())?;
        if !resp.status().is_success() {
            return Err(resp.status().to_string());
        }
        let v: Value = resp.json().await.map_err(|e| e.without_url().to_string())?;
        if v["apiVersion"] != PROTOCOL {
            return Err(format!("unknown protocol {}", v["apiVersion"]));
        }
        Ok(v["response"].clone())
    }
}

#[async_trait::async_trait]
impl Authenticator for WebhookAuth {
    async fn authenticate(&self, token: &str) -> Result<Option<Authenticated>, AuthFailure> {
        let r = match self.ask(token).await {
            Ok(r) => r,
            Err(e) => {
                return match self.hook.fail_mode {
                    FailMode::Closed => {
                        Err(AuthFailure::Unavailable(format!("verify webhook: {e}")))
                    }
                    FailMode::Open => Ok(None),
                };
            }
        };
        if r["authenticated"] != true {
            return Err(AuthFailure::Invalid("refused by the verify webhook".into()));
        }
        let tenant = r["tenant"]
            .as_str()
            .filter(|t| !t.is_empty())
            .ok_or_else(|| AuthFailure::Invalid("the verify webhook named no tenant".into()))?;
        Ok(Some(Authenticated {
            principal: crate::state::Principal {
                name: Principal::named(&format!(
                    "hook:{}",
                    r["name"].as_str().unwrap_or("unknown")
                ))
                .with_extra(
                    r["extra"]
                        .as_object()
                        .into_iter()
                        .flatten()
                        .filter_map(|(k, v)| v.as_str().map(|v| (k, v))),
                )
                .encode(),
                tenant: tenant.to_owned(),
                platform_admin: r["platformAdmin"] == true,
            },
            valid_for: Some(self.hook.cache_ttl),
        }))
    }
}

/// `200ms`, `30s`, `5m`, `1h`.
fn duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let (n, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: u64 = n
        .parse()
        .map_err(|_| format!("{s:?} is not a duration like 200ms or 30s"))?;
    Ok(match unit {
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(n * 60),
        "h" => Duration::from_secs(n * 3600),
        _ => return Err(format!("{s:?} is not a duration like 200ms or 30s")),
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HookFile {
    url: String,
    // Every hook states these three: there are no silent defaults.
    timeout: String,
    fail_mode: FailMode,
    cache_ttl: String,
    #[serde(default)]
    actions: Vec<Action>,
}

fn http_url(u: &str) -> Result<(), String> {
    if u.starts_with("https://") || u.starts_with("http://") {
        Ok(())
    } else {
        Err(format!("{u:?} is not an http(s) URL"))
    }
}

impl HookFile {
    fn hook(&self) -> Result<HookConfig, String> {
        http_url(&self.url)?;
        Ok(HookConfig {
            timeout: duration(&self.timeout)?,
            fail_mode: self.fail_mode,
            cache_ttl: duration(&self.cache_ttl)?,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OidcFile {
    issuer: String,
    audience: String,
    jwks_url: String,
    #[serde(default = "default_tenant_claim")]
    tenant_claim: String,
    admin_claim: Option<String>,
    admin_value: Option<String>,
    #[serde(default)]
    audit_claims: Vec<String>,
}

fn default_tenant_claim() -> String {
    "tenant".into()
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthFile {
    #[serde(default)]
    oidc: Vec<OidcFile>,
    #[serde(default)]
    webhook: Vec<HookFile>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmissionFile {
    #[serde(default)]
    webhook: Vec<HookFile>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct PlacementFile {
    #[serde(default)]
    strategy: Option<crate::place::Strategy>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default)]
    placement: PlacementFile,
    #[serde(default)]
    auth: AuthFile,
    #[serde(default)]
    admission: AdmissionFile,
}

impl Plugins {
    /// Loads a plugins file (`[placement]`, `[[auth.oidc]]`, `[[auth.webhook]]`,
    /// `[[admission.webhook]]`). Authenticators run in that order: OIDC, then webhooks.
    pub fn load(text: &str) -> Result<Self, String> {
        let f: File = toml::from_str(text).map_err(|e| e.to_string())?;
        let mut p = Plugins {
            placement: f.placement.strategy,
            ..Plugins::default()
        };
        for o in f.auth.oidc {
            http_url(&o.jwks_url)?;
            if o.admin_claim.is_some() != o.admin_value.is_some() {
                return Err("auth.oidc: set admin_claim and admin_value together".into());
            }
            p.auth.push(Arc::new(OidcAuth::new(OidcConfig {
                issuer: o.issuer,
                audience: o.audience,
                jwks_url: o.jwks_url,
                tenant_claim: o.tenant_claim,
                admin_claim: o.admin_claim,
                admin_value: o.admin_value,
                audit_claims: o.audit_claims,
            })?));
        }
        for w in f.auth.webhook {
            let hook = w.hook()?;
            // Authenticators answer from cache: a verify webhook must not run on every call.
            if hook.cache_ttl < Duration::from_secs(1) {
                return Err("auth.webhook: cache_ttl must be at least 1s".into());
            }
            p.auth.push(Arc::new(WebhookAuth::new(&w.url, hook)?));
        }
        for w in f.admission.webhook {
            p.admission.push(Arc::new(WebhookAdmission::new(
                &w.url,
                w.hook()?,
                w.actions.clone(),
            )?));
        }
        Ok(p)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn placement_strategy_is_optional() {
        assert_eq!(Plugins::load("").unwrap().placement, None);
        assert_eq!(
            Plugins::load("[placement]\nstrategy = \"spread\"")
                .unwrap()
                .placement,
            Some(crate::place::Strategy::Spread)
        );
    }

    #[test]
    fn a_plugins_file_loads_every_kind() {
        let p = Plugins::load(
            r#"
            [placement]
            strategy = "pack"

            [[auth.oidc]]
            issuer = "https://issuer.example"
            audience = "basera"
            jwks_url = "https://issuer.example/jwks"
            admin_claim = "groups"
            admin_value = "platform"

            [[auth.webhook]]
            url = "https://auth.example/verify"
            timeout = "500ms"
            fail_mode = "closed"
            cache_ttl = "60s"

            [[admission.webhook]]
            url = "https://billing.example/admit"
            timeout = "200ms"
            fail_mode = "open"
            cache_ttl = "30s"
            actions = ["create"]
            "#,
        )
        .unwrap();
        assert_eq!(p.placement, Some(crate::place::Strategy::Pack));
        assert_eq!(p.auth.len(), 2);
        assert_eq!(p.admission.len(), 1);
        assert_eq!(p.admission[0].actions(), &[Action::Create]);
    }

    #[test]
    fn mistakes_in_a_plugins_file_are_refused() {
        assert!(Plugins::load("[placement]\nstrategy = \"random\"").is_err());
        assert!(
            Plugins::load("[[admission.webhook]]\nurl = \"x\"").is_err(),
            "fail_mode is required"
        );
        assert!(
            Plugins::load(
                "[[admission.webhook]]\nurl = \"x\"\nfail_mode = \"open\"\ntimeout = \"soon\""
            )
            .is_err()
        );
        assert!(Plugins::load("[nonsense]\nx = 1").is_err());
        let hook = |extra: &str| {
            format!(
                "[[auth.webhook]]\nurl = \"https://a\"\ntimeout = \"1s\"\nfail_mode = \"closed\"\n{extra}"
            )
        };
        assert!(Plugins::load(&hook("")).is_err(), "cache_ttl is required");
        assert!(
            Plugins::load(&hook("cache_ttl = \"0s\"")).is_err(),
            "verify webhooks must cache"
        );
        assert!(Plugins::load(&hook("cache_ttl = \"30s\"")).is_ok());
        assert!(
            Plugins::load("[[admission.webhook]]\nurl = \"x\"\ntimeout = \"1s\"\nfail_mode = \"open\"\ncache_ttl = \"0s\"").is_err(),
            "not a URL"
        );
        assert!(
            Plugins::load("[[auth.oidc]]\nissuer = \"i\"\naudience = \"a\"\njwks_url = \"https://j\"\nadmin_claim = \"groups\"").is_err(),
            "admin_claim without admin_value"
        );
        assert!(Plugins::load("").is_ok());
    }
}
