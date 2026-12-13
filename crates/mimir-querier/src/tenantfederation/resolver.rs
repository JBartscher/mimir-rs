use mimir_common::tenant::{MultiResolver, Resolver, TenantError};

/// Request-scoped tenant identity, equivalent to the dskit org ID in context.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TenantContext {
    org_id: Option<String>,
}

impl TenantContext {
    pub fn new(org_id: impl Into<String>) -> Self {
        Self {
            org_id: Some(org_id.into()),
        }
    }

    pub fn org_id(&self) -> Option<&str> {
        self.org_id.as_deref()
    }

    /// Equivalent to user.InjectOrgID: returns a context carrying this tenant.
    pub fn with_org_id(&self, org_id: &str) -> Self {
        Self::new(org_id)
    }
}

/// Injectable tenant resolver. Implementations may reject or rewrite the IDs
/// derived from the request's org ID.
pub trait TenantResolver: Send + Sync {
    fn tenant_ids(&self, ctx: &TenantContext) -> Result<Vec<String>, TenantError>;
}

#[derive(Clone, Debug, Default)]
pub struct MultiTenantResolver;

impl MultiTenantResolver {
    pub fn new() -> Self {
        Self
    }
}

impl TenantResolver for MultiTenantResolver {
    fn tenant_ids(&self, ctx: &TenantContext) -> Result<Vec<String>, TenantError> {
        let org_id = ctx.org_id().ok_or(TenantError::NoOrgID)?;
        MultiResolver::new().tenant_ids(Some(org_id))
    }
}
