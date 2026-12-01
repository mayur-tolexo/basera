#![allow(clippy::unwrap_used, non_snake_case)]
mod common;
use basera_router::plugins::{FailMode, HookConfig, OidcAuth, OidcConfig, WebhookAuth};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

const ISS: &str = "https://issuer.example";

/// A fresh RSA key (PEM) and its modulus (base64url), from the openssl binary; `None` without it.
fn keypair() -> Option<(String, String)> {
    let dir = tempfile::tempdir().ok()?;
    let pem = dir.path().join("k.pem");
    let ok = std::process::Command::new("openssl")
        .args([
            "genpkey",
            "-algorithm",
            "RSA",
            "-pkeyopt",
            "rsa_keygen_bits:2048",
            "-out",
        ])
        .arg(&pem)
        .output()
        .ok()?
        .status
        .success();
    if !ok {
        return None;
    }
    let out = std::process::Command::new("openssl")
        .args(["rsa", "-noout", "-modulus", "-in"])
        .arg(&pem)
        .output()
        .ok()?;
    let hex = String::from_utf8(out.stdout).ok()?;
    let hex = hex.trim().split_once('=')?.1.to_owned();
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .filter_map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
        .collect();
    Some((std::fs::read_to_string(&pem).ok()?, base64url_bytes(&bytes)))
}

/// A JWKS endpoint serving whatever keys `keys` holds now.
async fn jwks(keys: Arc<std::sync::Mutex<Vec<Value>>>) -> String {
    let app = axum::Router::new().route(
        "/jwks",
        axum::routing::get(move || {
            let k = keys.clone();
            async move { axum::Json(json!({"keys": *k.lock().unwrap()})) }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/jwks", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    url
}

fn jwk(kid: &str, n: &str) -> Value {
    json!({"kty": "RSA", "kid": kid, "alg": "RS256", "use": "sig", "n": n.trim(), "e": "AQAB"})
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn token(key: &str, kid: &str, claims: Value) -> String {
    let mut h = Header::new(Algorithm::RS256);
    h.kid = Some(kid.into());
    encode(
        &h,
        &claims,
        &EncodingKey::from_rsa_pem(key.as_bytes()).unwrap(),
    )
    .unwrap()
}

fn claims(over: Value) -> Value {
    let mut c = json!({"iss": ISS, "aud": "basera", "sub": "alice", "tenant": "acme",
        "exp": now() + 300, "groups": ["dev"]});
    for (k, v) in over.as_object().unwrap() {
        c[k] = v.clone();
    }
    c
}

/// Who the chunk was told made a tool call on agent `a` with `token`.
async fn principal_seen(h: &common::Harness, token: &str) -> basera_core::audit::Principal {
    let r = h
        .http
        .post(format!(
            "{}/apis/basera.dev/v1alpha1/agents/a/tools/exec",
            h.base
        ))
        .bearer_auth(token)
        .json(&json!({"program": "true"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: Value = r.json().await.unwrap();
    basera_core::audit::Principal::decode(v["principal"].as_str().unwrap())
}

async fn list_as(h: &common::Harness, token: &str) -> reqwest::StatusCode {
    h.http
        .get(format!("{}/apis/basera.dev/v1alpha1/agents", h.base))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn oidc_tokens_are_verified_against_the_jwks() {
    let (Some((key1, n1)), Some((key2, n2))) = (keypair(), keypair()) else {
        return eprintln!("openssl unavailable: skipped");
    };
    let (KEY, KEY2, N, N2) = (key1.as_str(), key2.as_str(), n1.as_str(), n2.as_str());
    let keys = Arc::new(std::sync::Mutex::new(vec![jwk("k1", N)]));
    let url = jwks(keys.clone()).await;
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.plugins.auth.push(Arc::new(
            OidcAuth::new(OidcConfig {
                issuer: ISS.into(),
                audience: "basera".into(),
                jwks_url: url.clone(),
                tenant_claim: "tenant".into(),
                admin_claim: Some("groups".into()),
                admin_value: Some("platform".into()),
                audit_claims: vec!["email".into(), "groups".into(), "missing".into()],
            })
            .unwrap(),
        ));
    })
    .await
    else {
        return;
    };
    let good = token(KEY, "k1", claims(json!({})));
    assert_eq!(list_as(&h, &good).await, 200);
    // The agent belongs to the token's tenant.
    let r = h
        .http
        .put(h.url("a"))
        .bearer_auth(&good)
        .json(&json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "spec": {"state": "Running"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    assert_eq!(h.store_agents("acme").await, 1);
    // The claims named in audit_claims reach the chunk with the caller, for its audit trail.
    let with_claims = token(
        KEY,
        "k1",
        claims(json!({"email": "alice@example.com", "groups": ["dev", "ops"]})),
    );
    let p = principal_seen(&h, &with_claims).await;
    assert_eq!(p.kind, "oidc");
    assert_eq!(p.extra["email"], "alice@example.com");
    assert_eq!(p.extra["groups"], "dev,ops");
    assert!(!p.extra.contains_key("missing"));
    for (why, bad) in [
        (
            "issuer",
            token(KEY, "k1", claims(json!({"iss": "https://evil.example"}))),
        ),
        (
            "audience",
            token(KEY, "k1", claims(json!({"aud": "other"}))),
        ),
        (
            "expired",
            token(KEY, "k1", claims(json!({"exp": now() - 600}))),
        ),
        (
            "no tenant",
            token(KEY, "k1", claims(json!({"tenant": null}))),
        ),
        ("wrong key", token(KEY2, "k1", claims(json!({})))),
        ("unknown kid", token(KEY2, "k9", claims(json!({})))),
        (
            "not yet valid",
            token(KEY, "k1", claims(json!({"nbf": now() + 600}))),
        ),
    ] {
        assert_eq!(list_as(&h, &bad).await, 401, "{why}");
    }
    // alg none is never accepted.
    let none = format!(
        "{}.{}.",
        base64url(r#"{"alg":"none","typ":"JWT"}"#),
        base64url(&claims(json!({})).to_string())
    );
    assert_eq!(list_as(&h, &none).await, 401);
    // A rotated key is fetched when an unknown kid arrives (at most once a second).
    keys.lock().unwrap().push(jwk("k2", N2));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let rotated = token(KEY2, "k2", claims(json!({"sub": "bob"})));
    assert_eq!(list_as(&h, &rotated).await, 200);
    // Platform admin by claim.
    let admin = token(KEY, "k1", claims(json!({"groups": ["platform"]})));
    let r = h
        .http
        .get(format!("{}/cluster/v1/pools", h.base))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        h.http
            .get(format!("{}/cluster/v1/pools", h.base))
            .bearer_auth(&good)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    // Basera's own tokens still work alongside.
    assert_eq!(list_as(&h, &h.tokens["acme"]).await, 200);
}

fn base64url(s: &str) -> String {
    base64url_bytes(s.as_bytes())
}

fn base64url_bytes(b: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for c in b.chunks(3) {
        let n = (c[0] as u32) << 16
            | (*c.get(1).unwrap_or(&0) as u32) << 8
            | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..(c.len() + 1) {
            out.push(A[((n >> (18 - 6 * i)) & 63) as usize] as char);
        }
    }
    out
}

/// A verify webhook accepting "good-<tenant>" tokens, after `delay`.
async fn verifier(delay: Duration) -> String {
    let app = axum::Router::new().route(
        "/verify",
        axum::routing::post(move |axum::Json(v): axum::Json<Value>| async move {
            tokio::time::sleep(delay).await;
            let t = v["request"]["token"].as_str().unwrap_or("").to_owned();
            let resp = match t.strip_prefix("good-") {
                Some(tenant) => {
                    json!({"authenticated": true, "tenant": tenant, "name": "hook-user",
                           "extra": {"team": "red", "ignored": 7}})
                }
                None => json!({"authenticated": false}),
            };
            axum::Json(
                json!({"apiVersion": "basera.dev/v1", "kind": "TokenReview", "response": resp}),
            )
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/verify", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    url
}

#[tokio::test]
async fn a_verify_webhook_names_the_caller() {
    let url = verifier(Duration::ZERO).await;
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.plugins.auth.push(Arc::new(
            WebhookAuth::new(
                &url,
                HookConfig {
                    timeout: Duration::from_secs(2),
                    fail_mode: FailMode::Closed,
                    cache_ttl: Duration::from_secs(30),
                },
            )
            .unwrap(),
        ));
    })
    .await
    else {
        return;
    };
    assert_eq!(list_as(&h, "good-globex").await, 200);
    assert_eq!(list_as(&h, "bad").await, 401);
    // What the webhook adds in `extra` reaches the chunk with the caller.
    let r = h
        .http
        .put(h.url("a"))
        .bearer_auth("good-globex")
        .json(&json!({"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "spec": {"state": "Running"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    let p = principal_seen(&h, "good-globex").await;
    assert_eq!((p.id.as_str(), p.kind.as_str()), ("hook:hook-user", "hook"));
    assert_eq!(p.extra.get("team").map(String::as_str), Some("red"));
    assert!(!p.extra.contains_key("ignored"), "only strings");
}

#[tokio::test]
async fn a_hanging_verify_webhook_answers_unavailable_in_time() {
    let url = verifier(Duration::from_secs(30)).await;
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.plugins.auth.push(Arc::new(
            WebhookAuth::new(
                &url,
                HookConfig {
                    timeout: Duration::from_millis(200),
                    fail_mode: FailMode::Closed,
                    cache_ttl: Duration::from_secs(30),
                },
            )
            .unwrap(),
        ));
    })
    .await
    else {
        return;
    };
    let started = std::time::Instant::now();
    assert_eq!(list_as(&h, "good-globex").await, 503);
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[tokio::test]
async fn two_issuers_and_a_webhook_share_the_chain() {
    let (Some((ka, na)), Some((kb, nb))) = (keypair(), keypair()) else {
        return eprintln!("openssl unavailable: skipped");
    };
    let url_a = jwks(Arc::new(std::sync::Mutex::new(vec![jwk("a1", &na)]))).await;
    let url_b = jwks(Arc::new(std::sync::Mutex::new(vec![jwk("b1", &nb)]))).await;
    let hook = verifier(Duration::ZERO).await;
    let oidc = |iss: &str, url: &str| {
        Arc::new(
            OidcAuth::new(OidcConfig {
                issuer: iss.into(),
                audience: "basera".into(),
                jwks_url: url.into(),
                tenant_claim: "tenant".into(),
                admin_claim: None,
                admin_value: None,
                audit_claims: vec![],
            })
            .unwrap(),
        )
    };
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.plugins.auth.push(oidc("https://a.example", &url_a));
        c.plugins.auth.push(oidc("https://b.example", &url_b));
        c.plugins.auth.push(Arc::new(
            WebhookAuth::new(
                &hook,
                HookConfig {
                    timeout: Duration::from_secs(2),
                    fail_mode: FailMode::Closed,
                    cache_ttl: Duration::from_secs(30),
                },
            )
            .unwrap(),
        ));
    })
    .await
    else {
        return;
    };
    let from_b = token(&kb, "b1", claims(json!({"iss": "https://b.example"})));
    assert_eq!(
        list_as(&h, &from_b).await,
        200,
        "the second issuer is reached"
    );
    let from_a = token(&ka, "a1", claims(json!({"iss": "https://a.example"})));
    assert_eq!(list_as(&h, &from_a).await, 200);
    // A dotted token no issuer claims goes on to the webhook.
    assert_eq!(list_as(&h, "good-globex.with.dots").await, 200);
}

#[tokio::test]
async fn a_token_refused_later_is_not_revived_by_an_outage() {
    // A verifier that accepts once, then refuses, then hangs.
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let c = n.clone();
    let app = axum::Router::new().route(
        "/verify",
        axum::routing::post(move || {
            let c = c.clone();
            async move {
                let k = c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if k >= 2 {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
                let resp = if k == 0 {
                    json!({"authenticated": true, "tenant": "acme", "name": "x"})
                } else {
                    json!({"authenticated": false})
                };
                axum::Json(
                    json!({"apiVersion": "basera.dev/v1", "kind": "TokenReview", "response": resp}),
                )
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/verify", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let Some(h) = common::harness_cfg(&[("c1", 8)], |c| {
        c.token_cache_ttl = Duration::from_millis(100);
        c.plugins.auth.push(Arc::new(
            WebhookAuth::new(
                &url,
                HookConfig {
                    timeout: Duration::from_millis(200),
                    fail_mode: FailMode::Closed,
                    cache_ttl: Duration::from_millis(100),
                },
            )
            .unwrap(),
        ));
    })
    .await
    else {
        return;
    };
    assert_eq!(list_as(&h, "tok").await, 200);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(list_as(&h, "tok").await, 401, "revoked");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        list_as(&h, "tok").await,
        503,
        "an outage doesn't bring it back"
    );
}

#[tokio::test]
async fn a_tokens_labels_reach_its_callers_audit_details() {
    let Some(h) = common::harness(&[("c1", 8)]).await else {
        return;
    };
    let made: Value = h
        .http
        .post(format!("{}/tokens", h.base))
        .bearer_auth(&h.tokens["admin"])
        .json(&json!({"name": "ci", "tenant": "acme", "labels": {"team": "red"}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = made["token"].as_str().unwrap_or_else(|| panic!("{made}"));
    assert_eq!(made["labels"]["team"], "red");
    assert_eq!(
        h.put("acme", "a", json!({"spec": {"state": "Running"}}))
            .await
            .status(),
        201
    );
    let p = principal_seen(&h, token).await;
    assert_eq!((p.id.as_str(), p.kind.as_str()), ("token:ci", "token"));
    assert_eq!(p.extra["team"], "red");
    let too_many: serde_json::Map<String, Value> =
        (0..17).map(|i| (format!("k{i}"), json!("v"))).collect();
    let r = h
        .http
        .post(format!("{}/tokens", h.base))
        .bearer_auth(&h.tokens["admin"])
        .json(&json!({"name": "ci2", "tenant": "acme", "labels": too_many}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 422);
}
