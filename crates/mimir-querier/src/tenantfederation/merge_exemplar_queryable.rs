//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_exemplar_queryable.go

use std::collections::BTreeSet;
use std::marker::PhantomData;

use crate::labelaccess::{Exemplar, QueryResult};
use crate::tenantfederation::{
    filter_values_by_matchers, set_labels_retain_existing, MultiTenantResolver, TenantContext,
    TenantResolver, DEFAULT_TENANT_LABEL,
};
use mimir_tsdb::labels::Label;
use mimir_tsdb::matcher::LabelMatcher;

/// `Sync` because tenant selects run concurrently, bounded by `-tenant-federation.max-concurrent`.
pub trait ExemplarQuerier: Sync {
    fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<QueryResult>, String>;
}

pub struct MergeExemplarQuerier<Q> {
    pub tenants: Vec<String>,
    pub queriers: Vec<Q>,
    pub id_label_name: String,
    /// `-tenant-federation.max-concurrent`: tenants queried in parallel (0 = no explicit limit).
    pub max_concurrency: usize,
}

impl<Q: ExemplarQuerier> MergeExemplarQuerier<Q> {
    pub fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<QueryResult>, String> {
        let (matched, filtered) =
            filter_tenants_and_rewrite_matchers(&self.id_label_name, &self.tenants, matchers);
        let jobs: Vec<(&String, &Q)> = self
            .tenants
            .iter()
            .enumerate()
            .filter(|(_, tenant_id)| matched.contains(*tenant_id))
            .filter_map(|(idx, tenant_id)| self.queriers.get(idx).map(|q| (tenant_id, q)))
            .collect();
        let max_concurrency = if super::tracing_hooks::is_capturing() {
            1
        } else {
            self.max_concurrency
        };
        let selected =
            super::merge_queryable::run_bounded(&jobs, max_concurrency, |(_, querier)| {
                querier.select(start_ms, end_ms, &filtered)
            });
        let mut results = Vec::new();
        for ((tenant_id, _), tenant_results) in jobs.iter().zip(selected) {
            let tenant_results = tenant_results.map_err(|err| {
                format!("unable to run federated exemplar query for {tenant_id}: {err}")
            })?;
            for mut result in tenant_results {
                result.series_labels = set_labels_retain_existing(
                    &result.series_labels,
                    &[Label::new(self.id_label_name.clone(), (*tenant_id).clone())],
                );
                results.push(result);
            }
        }
        Ok(results)
    }
}

pub fn filter_tenants_and_rewrite_matchers(
    id_label_name: &str,
    tenants: &[String],
    matcher_sets: &[Vec<LabelMatcher>],
) -> (BTreeSet<String>, Vec<Vec<LabelMatcher>>) {
    if matcher_sets.is_empty() {
        return (tenants.iter().cloned().collect(), Vec::new());
    }

    let mut matched = BTreeSet::new();
    let mut rewritten_sets = Vec::with_capacity(matcher_sets.len());
    for matchers in matcher_sets {
        let (set_matched, rewritten) = filter_values_by_matchers(id_label_name, tenants, matchers);
        matched.extend(set_matched);
        rewritten_sets.push(rewritten);
    }
    (matched, rewritten_sets)
}

/// Produces the upstream querier for one tenant. The supplied context carries
/// the tenant org ID being queried.
pub trait ExemplarQueryable<Q> {
    fn exemplar_querier(&self, ctx: &TenantContext) -> Result<Q, String>;
}

pub enum MergeExemplarQuerierResult<Q> {
    Upstream(Q),
    Merged(MergeExemplarQuerier<Q>),
}

pub struct MergeExemplarQueryable<Q, F> {
    pub id_label_name: String,
    pub bypass_with_single_querier: bool,
    pub max_concurrency: usize,
    pub upstream: F,
    tenants_queried: Option<prometheus::Histogram>,
    querier_type: PhantomData<fn() -> Q>,
}

impl<Q, F: ExemplarQueryable<Q>> MergeExemplarQueryable<Q, F> {
    pub fn new(upstream: F, bypass_with_single_querier: bool, max_concurrency: usize) -> Self {
        Self {
            id_label_name: DEFAULT_TENANT_LABEL.to_string(),
            bypass_with_single_querier,
            max_concurrency,
            upstream,
            tenants_queried: None,
            querier_type: PhantomData,
        }
    }

    /// The `cortex_querier_federation_exemplar_tenants_queried` histogram of
    /// NewMergeExemplarQueryable, see [`new_exemplar_tenants_queried_histogram`].
    pub fn with_tenants_queried(mut self, histogram: Option<prometheus::Histogram>) -> Self {
        self.tenants_queried = histogram;
        self
    }

    pub fn with_id_label_name(mut self, id_label_name: impl Into<String>) -> Self {
        self.id_label_name = id_label_name.into();
        self
    }

    pub fn exemplar_querier(
        &self,
        ctx: &TenantContext,
    ) -> Result<MergeExemplarQuerierResult<Q>, String> {
        let tenant_ids = MultiTenantResolver::new()
            .tenant_ids(ctx)
            .map_err(|err| err.to_string())?;
        let mut queriers = Vec::with_capacity(tenant_ids.len());
        for tenant_id in &tenant_ids {
            queriers.push(
                self.upstream
                    .exemplar_querier(&ctx.with_org_id(tenant_id))?,
            );
        }
        if let Some(histogram) = &self.tenants_queried {
            histogram.observe(tenant_ids.len() as f64);
        }
        if self.bypass_with_single_querier && queriers.len() == 1 {
            if let Some(querier) = queriers.pop() {
                return Ok(MergeExemplarQuerierResult::Upstream(querier));
            }
        }
        Ok(MergeExemplarQuerierResult::Merged(MergeExemplarQuerier {
            tenants: tenant_ids,
            queriers,
            id_label_name: self.id_label_name.clone(),
            max_concurrency: self.max_concurrency,
        }))
    }
}

pub fn new_exemplar_tenants_queried_histogram(
    registry: &prometheus::Registry,
    const_labels: std::collections::HashMap<String, String>,
) -> Result<prometheus::Histogram, prometheus::Error> {
    super::merge_queryable::new_tenants_queried_histogram(
        "cortex_querier_federation_exemplar_tenants_queried",
        "Number of tenants queried for a single exemplar query.",
        registry,
        const_labels,
    )
}

pub fn make_exemplar(
    labels: mimir_tsdb::labels::Labels,
    value: f64,
    timestamp_ms: i64,
) -> Exemplar {
    Exemplar {
        labels,
        value,
        timestamp_ms,
    }
}

#[allow(dead_code)]
fn _default_label() -> &'static str {
    DEFAULT_TENANT_LABEL
}
