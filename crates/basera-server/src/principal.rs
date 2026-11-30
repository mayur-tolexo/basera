use basera_core::TenantId;

/// Who is calling. Tenant-scoped objects always land in `tenant`, whatever a body says (F2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub name: String,
    pub tenant: Option<TenantId>,
    /// May write platform-scoped kinds such as `ResourceDefinition`.
    pub platform_admin: bool,
    /// Named by a cluster router rather than authenticated here.
    pub cluster: bool,
}
