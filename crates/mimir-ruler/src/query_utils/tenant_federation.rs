//! Tenant federation support for rule groups.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/tenant_federation.go.

use std::collections::HashMap;

use mimir_common::tenant::{join_tenant_ids, normalize_tenant_ids, parse_single_tenant_id};
use mimir_proto::rulespb::RuleGroupDesc;

pub const TENANT_FEDERATION_FLAG: &str = "ruler.tenant-federation.enabled";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TenantFederationConfig {
    pub enabled: bool,
}

pub fn federated_group_context(
    mut ctx: crate::query_utils::QueryContext,
    group: &RuleGroupDesc,
) -> crate::query_utils::QueryContext {
    if group.source_tenants.is_empty() {
        return ctx;
    }
    ctx.source_tenants = group.source_tenants.clone();
    ctx
}

pub fn extract_tenant_ids(
    ctx: &crate::query_utils::QueryContext,
) -> Result<String, mimir_common::tenant::TenantError> {
    if !ctx.source_tenants.is_empty() {
        return Ok(join_tenant_ids(&normalize_tenant_ids(
            ctx.source_tenants.clone(),
        )));
    }
    let tenant = ctx
        .tenant_id
        .as_deref()
        .ok_or(mimir_common::tenant::TenantError::NoOrgID)?;
    parse_single_tenant_id(tenant)
}

pub fn tenant_federation_query_func<F, G>(
    ctx: &crate::query_utils::QueryContext,
    regular_query: F,
    federated_query: G,
) -> Result<mimir_promql::engine::Vector, String>
where
    F: FnOnce(&crate::query_utils::QueryContext) -> Result<mimir_promql::engine::Vector, String>,
    G: FnOnce(&crate::query_utils::QueryContext) -> Result<mimir_promql::engine::Vector, String>,
{
    if ctx.source_tenants.is_empty() {
        return regular_query(ctx);
    }
    let mut federated = ctx.clone();
    federated.tenant_id = Some(join_tenant_ids(&normalize_tenant_ids(
        ctx.source_tenants.clone(),
    )));
    federated_query(&federated)
}

pub fn remove_federated_rule_groups(groups: &mut HashMap<String, Vec<RuleGroupDesc>>) {
    for group_list in groups.values_mut() {
        group_list.retain(|group| group.source_tenants.is_empty());
    }
}

pub fn remove_federated_rule_groups_with_log<F>(
    groups: &mut HashMap<String, Vec<RuleGroupDesc>>,
    mut log: F,
) where
    F: FnMut(&RuleGroupDesc),
{
    for group_list in groups.values_mut() {
        let mut kept = Vec::with_capacity(group_list.len());
        for group in group_list.drain(..) {
            if group.source_tenants.is_empty() {
                kept.push(group);
            } else {
                log(&group);
            }
        }
        *group_list = kept;
    }
}
