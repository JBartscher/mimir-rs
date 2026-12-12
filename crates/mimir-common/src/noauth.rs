//! Ported from github.com/grafana/mimir/pkg/util/noauth/no_auth.go.

use hyper::{HeaderMap, Request};

use crate::propagation::Context;
use crate::tenant::ORG_ID_HEADER_NAME;

/// Injects the configured tenant ID into a request context when multitenancy is disabled.
#[derive(Debug, Clone)]
pub struct NoAuthTenant {
    tenant_id: String,
}

impl NoAuthTenant {
    pub fn new(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
        }
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// For the outgoing transport boundary, not inbound HTTP middleware.
    pub fn inject_headers(&self, headers: &mut HeaderMap) {
        if let Ok(value) = self.tenant_id.parse() {
            headers.insert(ORG_ID_HEADER_NAME, value);
        }
    }

    pub fn from_context(ctx: &Context) -> Option<&Self> {
        ctx.typed_value::<Self, Self>(ORG_ID_HEADER_NAME)
    }

    pub fn wrap_request<B>(&self, request: &mut Request<B>) {
        let parent = request
            .extensions()
            .get::<Context>()
            .cloned()
            .unwrap_or_default();
        request
            .extensions_mut()
            .insert(parent.with_typed_value::<Self, _>(ORG_ID_HEADER_NAME, self.clone()));
    }
}

/// HTTP middleware that injects `no_multitenancy_tenant` unless auth is enabled.
#[derive(Debug, Clone)]
pub struct NoAuthMiddleware {
    pub multitenancy_enabled: bool,
    pub no_multitenancy_tenant: String,
    pub no_grpc_auth_on: Vec<String>,
}

impl NoAuthMiddleware {
    pub fn new(
        multitenancy_enabled: bool,
        no_multitenancy_tenant: impl Into<String>,
        no_grpc_auth_on: Vec<String>,
    ) -> Self {
        Self {
            multitenancy_enabled,
            no_multitenancy_tenant: no_multitenancy_tenant.into(),
            no_grpc_auth_on,
        }
    }

    /// Returns true when the gRPC method bypasses the user-header auth interceptor.
    pub fn grpc_method_is_ignored(&self, full_method: &str) -> bool {
        self.multitenancy_enabled
            && self
                .no_grpc_auth_on
                .iter()
                .any(|method| method == full_method)
    }

    pub fn apply_http<B>(&self, request: &mut Request<B>) {
        if !self.multitenancy_enabled {
            NoAuthTenant::new(self.no_multitenancy_tenant.clone()).wrap_request(request);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_disabled_multitenancy_sets_only_local_tenant() {
        let mw = NoAuthMiddleware::new(false, "anonymous", vec![]);
        for incoming in [None, Some("other")] {
            let mut req = Request::new(());
            if let Some(id) = incoming {
                req.headers_mut()
                    .insert(ORG_ID_HEADER_NAME, id.parse().unwrap());
            }
            mw.apply_http(&mut req);
            let ctx = req.extensions().get::<Context>().unwrap();
            assert_eq!(
                NoAuthTenant::from_context(ctx).unwrap().tenant_id(),
                "anonymous"
            );
            assert_eq!(
                req.headers()
                    .get(ORG_ID_HEADER_NAME)
                    .map(|v| v.to_str().unwrap()),
                incoming
            );
        }
    }

    #[test]
    fn test_enabled_multitenancy_leaves_headers_untouched() {
        let mw = NoAuthMiddleware::new(true, "anonymous", vec!["/ignored".to_string()]);
        let mut req = Request::builder().body(()).unwrap();
        mw.apply_http(&mut req);
        assert!(req.headers().is_empty());
        assert!(req.extensions().get::<Context>().is_none());
        assert!(mw.grpc_method_is_ignored("/ignored"));
        assert!(!mw.grpc_method_is_ignored("/authenticated"));
    }
}
