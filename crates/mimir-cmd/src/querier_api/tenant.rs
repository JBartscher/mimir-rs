//! Ported from github.com/grafana/dskit/middleware (AuthenticateUser),
//! github.com/grafana/mimir/pkg/api/tenant.go (newTenantValidationMiddleware) and
//! github.com/grafana/dskit/tenant/resolver.go (TenantID / TenantIDs).

use axum::http::HeaderMap;
use axum::response::Response;
use mimir_common::tenant::{self, TenantError};

use super::http_error;
use crate::targets_querier::QuerierModule;

const TOO_MANY_TENANTS: &str =
    "too many tenant IDs present in the request. max: {max} actual: {actual}";

/// Resolves the request tenant the way the auth and tenant-validation middlewares do. A single
/// tenant yields its ID; with tenant federation enabled several tenants yield the normalized IDs
/// joined with '|'.
pub(crate) fn resolve_query_tenant(
    module: &QuerierModule,
    headers: &HeaderMap,
) -> Result<String, Response> {
    resolve(
        headers,
        module.tenant_federation_enabled,
        module.tenant_federation_max_tenants,
    )
}

pub(crate) fn resolve(
    headers: &HeaderMap,
    federation: bool,
    max_tenants: usize,
) -> Result<String, Response> {
    let ids = match tenant::extract_tenant_ids_from_http_headers(headers) {
        Ok(ids) => ids,
        Err(err) => return Err(http_error(401, &err.to_string())),
    };
    let actual = ids.len();
    if !federation && actual > 1 {
        return Err(http_error(422, &too_many(1, actual)));
    }
    if federation && max_tenants > 0 && actual > max_tenants {
        return Err(http_error(422, &too_many(max_tenants, actual)));
    }
    Ok(tenant::join_tenant_ids(&ids))
}

fn too_many(max: usize, actual: usize) -> String {
    TOO_MANY_TENANTS
        .replace("{max}", &max.to_string())
        .replace("{actual}", &actual.to_string())
}

/// tenant.TenantID on an already validated tenant string: several tenants are rejected.
pub(crate) fn single_tenant(tenant_id: &str) -> Result<&str, String> {
    if tenant_id.contains('|') {
        return Err(TenantError::TooManyOrgIDs.to_string());
    }
    Ok(tenant_id)
}
