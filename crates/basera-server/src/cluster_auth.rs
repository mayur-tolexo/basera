//! Requests from a cluster router, which authenticated the caller and names them in headers.
//! Trusted only with the shared cluster secret; only routers may reach a chunk's API.

use crate::Principal;
use axum::http::HeaderMap;
use basera_core::TenantId;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub use basera_core::cluster::{ADMIN, NAME, SECRET, TENANT};

#[derive(Clone)]
pub struct ClusterTrust {
    secret: String,
    /// What edges following the route feed present for forwarded calls.
    edge: String,
    /// Set while this chunk's lease may have lapsed: routed calls are refused.
    fence: Option<Arc<AtomicBool>>,
    /// A dedicated pool's tenant: calls for any other are refused.
    tenant: Option<TenantId>,
}

impl std::fmt::Debug for ClusterTrust {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClusterTrust")
    }
}

impl ClusterTrust {
    pub fn new(secret: String) -> Result<Self, String> {
        let secret = secret.trim().to_owned();
        if secret.len() < 32 {
            return Err("the cluster secret must be at least 32 characters".into());
        }
        Ok(Self {
            edge: basera_core::cluster::edge_secret(&secret),
            secret,
            fence: None,
            tenant: None,
        })
    }

    /// Serves only `tenant`, as a chunk of its dedicated pool.
    pub fn with_tenant(mut self, tenant: TenantId) -> Self {
        self.tenant = Some(tenant);
        self
    }

    /// Whether a call for `tenant` may be served here.
    pub fn allows(&self, tenant: Option<&TenantId>) -> bool {
        self.tenant.is_none() || self.tenant.as_ref() == tenant
    }

    pub fn with_fence(mut self, fence: Arc<AtomicBool>) -> Self {
        self.fence = Some(fence);
        self
    }

    pub fn fenced(&self) -> bool {
        self.fence
            .as_ref()
            .is_some_and(|f| f.load(Ordering::SeqCst))
    }

    /// `Ok(None)`: no cluster secret, authenticate another way. `Err`: a wrong secret or bad headers.
    pub fn principal(&self, h: &HeaderMap) -> Result<Option<Principal>, &'static str> {
        let Some(given) = h.get(SECRET).and_then(|v| v.to_str().ok()) else {
            return Ok(None);
        };
        if !crate::auth::constant_time_eq(given, &self.secret)
            && !crate::auth::constant_time_eq(given, &self.edge)
        {
            return Err("wrong cluster secret");
        }
        let get = |k: &str| h.get(k).and_then(|v| v.to_str().ok());
        let tenant = match get(TENANT) {
            Some(t) => Some(TenantId::new(t).map_err(|_| "bad tenant header")?),
            None => None,
        };
        Ok(Some(Principal {
            name: get(NAME).unwrap_or("cluster").to_owned(),
            tenant,
            platform_admin: get(ADMIN) == Some("true"),
            cluster: true,
        }))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use axum::http::HeaderMap;

    fn h(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut m = HeaderMap::new();
        for (k, v) in pairs {
            m.insert(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        m
    }

    #[test]
    fn trusts_only_the_right_secret() {
        let t = ClusterTrust::new("s".repeat(40)).unwrap();
        let ok = h(&[
            ("x-basera-cluster-secret", &"s".repeat(40)),
            ("x-basera-tenant", "acme"),
            ("x-basera-principal", "token:ci"),
        ]);
        let p = t.principal(&ok).unwrap().unwrap();
        assert_eq!(p.tenant.unwrap().as_str(), "acme");
        assert_eq!(p.name, "token:ci");
        assert!(p.cluster && !p.platform_admin);
        let bad = h(&[
            ("x-basera-cluster-secret", "nope"),
            ("x-basera-tenant", "acme"),
        ]);
        assert!(t.principal(&bad).is_err());
        assert!(
            t.principal(&h(&[])).unwrap().is_none(),
            "no secret: fall through to tokens"
        );
        assert!(ClusterTrust::new("short".into()).is_err());
    }

    #[test]
    fn trusts_an_edge_with_the_derived_secret() {
        let secret = "s".repeat(40);
        let t = ClusterTrust::new(secret.clone()).unwrap();
        let edge = basera_core::cluster::edge_secret(&secret);
        let p = t
            .principal(&h(&[
                ("x-basera-cluster-secret", &edge),
                ("x-basera-tenant", "acme"),
            ]))
            .unwrap()
            .unwrap();
        assert_eq!(p.tenant.unwrap().as_str(), "acme");
    }

    #[test]
    fn admin_flag_and_bad_tenant() {
        let t = ClusterTrust::new("s".repeat(40)).unwrap();
        let admin = h(&[
            ("x-basera-cluster-secret", &"s".repeat(40)),
            ("x-basera-tenant", "acme"),
            ("x-basera-principal", "token:admin"),
            ("x-basera-admin", "true"),
        ]);
        assert!(t.principal(&admin).unwrap().unwrap().platform_admin);
        let bad = h(&[
            ("x-basera-cluster-secret", &"s".repeat(40)),
            ("x-basera-tenant", "Not A Tenant"),
        ]);
        assert!(t.principal(&bad).is_err());
    }
}
