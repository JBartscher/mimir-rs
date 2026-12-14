//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_metadata.go

use crate::distributor_queryable::ScrapeMetadata;
use crate::tenantfederation::TenantContext;
use mimir_common::tenant::{MultiResolver, Resolver, TenantError};

pub trait MetadataSupplier {
    fn metrics_metadata(&self, tenant_id: &str) -> Result<Vec<ScrapeMetadata>, String>;
}

pub trait TenantMetadataSupplier: Sync {
    fn metrics_metadata(&self, ctx: &TenantContext) -> Result<Vec<ScrapeMetadata>, String>;
}

pub struct MergeMetadataSupplier<'a> {
    next: &'a dyn TenantMetadataSupplier,
    max_concurrency: usize,
}

impl<'a> MergeMetadataSupplier<'a> {
    pub fn new(next: &'a dyn TenantMetadataSupplier, max_concurrency: usize) -> Self {
        Self {
            next,
            max_concurrency,
        }
    }

    pub fn metrics_metadata(&self, ctx: &TenantContext) -> Result<Vec<ScrapeMetadata>, String> {
        let org_id = ctx
            .org_id()
            .ok_or(TenantError::NoOrgID)
            .map_err(|err| err.to_string())?;
        let tenant_ids = MultiResolver::new()
            .tenant_ids(Some(org_id))
            .map_err(|err| err.to_string())?;
        if tenant_ids.len() == 1 {
            return self.next.metrics_metadata(ctx);
        }
        let mut unique = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        let results = super::merge_queryable::run_bounded(
            &tenant_ids,
            self.max_concurrency,
            |tenant_id| {
                let ctx = TenantContext::new(tenant_id.clone());
                self.next.metrics_metadata(&ctx)
            },
        );
        for (tenant_id, result) in tenant_ids.iter().zip(results) {
            let metadata = result.map_err(|err| {
                format!("unable to run federated metadata request for {tenant_id}: {err}")
            })?;
            for item in metadata {
                let key = (
                    item.metric_family.clone(),
                    item.metric_type.clone(),
                    item.help.clone(),
                    item.unit.clone(),
                );
                if unique.insert(key) {
                    out.push(item);
                }
            }
        }
        Ok(out)
    }
}

pub fn merge_metadata_suppliers(
    supplier: &dyn MetadataSupplier,
    tenant_ids: &[String],
) -> Result<Vec<ScrapeMetadata>, String> {
    if tenant_ids.is_empty() {
        return Err("no org id".into());
    }
    if tenant_ids.len() == 1 {
        return supplier.metrics_metadata(&tenant_ids[0]);
    }
    let mut unique = std::collections::BTreeSet::new();
    for tenant_id in tenant_ids {
        let metadata = supplier.metrics_metadata(tenant_id).map_err(|err| {
            format!("unable to run federated metadata request for {tenant_id}: {err}")
        })?;
        for item in metadata {
            unique.insert((item.metric_family, item.metric_type, item.help, item.unit));
        }
    }
    Ok(unique
        .into_iter()
        .map(|(metric_family, metric_type, help, unit)| ScrapeMetadata {
            metric_family,
            metric_type,
            help,
            unit,
        })
        .collect())
}
