mod series_set;
mod types;

pub use series_set::{AddLabelsSeriesSet, ErrorSeriesSet, MergeSeriesSet};
pub use types::{
    MergeQuerier, MergeQuerierUpstream, MetricMetadataMap, MultiTenantSelectFunc,
    SelectMergeQuerier, UpstreamQuerier, UpstreamQueryable,
};

use mimir_promql::engine::storage::{SelectHints, SeriesSet};
use mimir_tsdb::labels::Label;
use mimir_tsdb::matcher::LabelMatcher;

use super::search::SearchHints;
use super::TenantContext;

type LabelQueryResult = (Vec<String>, Vec<String>);

#[allow(clippy::too_many_arguments)]
pub fn default_multi_tenant_select_func(
    ctx: &TenantContext,
    jobs: &[String],
    upstream: &dyn SelectMergeQuerier,
    id_label_name: &str,
    _max_concurrency: usize,
    sort_series: bool,
    hints: &SelectHints,
    matchers: &[LabelMatcher],
) -> Box<dyn SeriesSet> {
    super::tracing_hooks::record_tenant_span("mergeQuerier.Select", ctx);
    let mut sets: Vec<Box<dyn SeriesSet>> = Vec::with_capacity(jobs.len());
    for id in jobs {
        let set = upstream.select(ctx, id, sort_series, hints, matchers);
        sets.push(Box::new(AddLabelsSeriesSet::new(
            set,
            vec![Label::new(id_label_name, id)],
        )));
    }
    Box::new(MergeSeriesSet::new(sets, 0))
}

pub fn merge_distinct_string_slice_with_tenants<F>(
    ids: &[String],
    mut fetch: F,
) -> Result<LabelQueryResult, String>
where
    F: FnMut(&str) -> Result<LabelQueryResult, String>,
{
    let mut results = std::collections::BTreeSet::new();
    let mut warnings = Vec::new();
    for id in ids {
        let (values, mut new_warnings) = fetch(id).map_err(|err| {
            format!(
                "error querying {} {}: {}",
                super::labels::rewrite_label_name("__tenant_id__"),
                id,
                err
            )
        })?;
        results.extend(values);
        warnings.append(&mut new_warnings);
    }
    Ok((results.into_iter().collect(), warnings))
}

pub fn search_synthetic_ids(
    ids: &[String],
    matched_ids: &std::collections::BTreeSet<String>,
    params: Option<&crate::streaminglabelvalues::params::Params>,
    hints: &SearchHints,
) -> Box<dyn super::search::SearchResultSet> {
    super::search::search_synthetic_ids(ids, matched_ids, params, hints)
}


/// Concrete `mimir_storage::lazyquery::Queryable` implementing tenant federation across
/// pipe-separated multi-tenant IDs (e.g. `tenant-a|tenant-b`).
pub struct FederatedMergeQueryable {
    upstream: std::sync::Arc<dyn mimir_storage::lazyquery::Queryable>,
    id_label_name: String,
    max_tenants: usize,
    resolver: super::MultiTenantResolver,
    tenants_queried: Option<prometheus::Histogram>,
    bypass_single_tenant: bool,
}

/// `tenantsQueried` histogram of NewMergeQueryable / NewMergeExemplarQueryable, registered with
/// the caller's constant labels (`prometheus.WrapRegistererWith`).
pub fn new_tenants_queried_histogram(
    name: &str,
    help: &str,
    registry: &prometheus::Registry,
    const_labels: std::collections::HashMap<String, String>,
) -> Result<prometheus::Histogram, prometheus::Error> {
    let histogram = prometheus::Histogram::with_opts(
        prometheus::HistogramOpts::new(name, help)
            .const_labels(const_labels)
            .buckets(vec![1.0, 2.0, 4.0, 8.0, 16.0, 32.0]),
    )?;
    registry.register(Box::new(histogram.clone()))?;
    Ok(histogram)
}

impl FederatedMergeQueryable {
    pub fn new(
        upstream: std::sync::Arc<dyn mimir_storage::lazyquery::Queryable>,
        id_label_name: impl Into<String>,
        max_tenants: usize,
    ) -> Self {
        Self {
            upstream,
            id_label_name: id_label_name.into(),
            max_tenants,
            resolver: super::MultiTenantResolver::new(),
            tenants_queried: None,
            bypass_single_tenant: true,
        }
    }

    /// `bypassWithSingleID` of NewMergeQueryable. With `false`, a single-tenant request still goes
    /// through the merge path, so the id label is added and synthetic id matchers are honoured
    /// (the ruler's federated queryable).
    pub fn with_bypass_single_tenant(mut self, bypass: bool) -> Self {
        self.bypass_single_tenant = bypass;
        self
    }

    /// Registers `cortex_querier_federation_tenants_queried` like NewMergeQueryable.
    pub fn with_registry(
        mut self,
        registry: &prometheus::Registry,
        const_labels: std::collections::HashMap<String, String>,
    ) -> Result<Self, prometheus::Error> {
        self.tenants_queried = Some(new_tenants_queried_histogram(
            "cortex_querier_federation_tenants_queried",
            "Number of tenants queried for a single standard query.",
            registry,
            const_labels,
        )?);
        Ok(self)
    }
}

impl mimir_storage::lazyquery::Queryable for FederatedMergeQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, String> {
        Ok(Box::new(FederatedMergeQuerier {
            upstream: self.upstream.querier(mint, maxt)?,
            id_label_name: self.id_label_name.clone(),
            max_tenants: self.max_tenants,
            resolver: self.resolver.clone(),
            tenants_queried: self.tenants_queried.clone(),
            bypass_single_tenant: self.bypass_single_tenant,
        }))
    }
}

pub struct FederatedMergeQuerier {
    upstream: Box<dyn mimir_storage::lazyquery::Querier>,
    id_label_name: String,
    max_tenants: usize,
    resolver: super::MultiTenantResolver,
    tenants_queried: Option<prometheus::Histogram>,
    bypass_single_tenant: bool,
}

impl Drop for FederatedMergeQuerier {
    fn drop(&mut self) {
        let _ = self.upstream.close();
    }
}

impl FederatedMergeQuerier {
    fn bypasses(&self, tenants: &[String]) -> bool {
        tenants.is_empty() || (self.bypass_single_tenant && tenants.len() == 1)
    }

    fn resolve_tenants(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
    ) -> Result<Vec<String>, String> {
        use super::TenantResolver;
        let tenant_ctx = match ctx.tenant_id.as_deref() {
            Some(id) => TenantContext::new(id),
            None => TenantContext::default(),
        };
        let tenants = self
            .resolver
            .tenant_ids(&tenant_ctx)
            .map_err(|err| err.to_string())?;
        if let Some(histogram) = &self.tenants_queried {
            histogram.observe(tenants.len() as f64);
        }
        if self.max_tenants > 0 && tenants.len() > self.max_tenants {
            return Err(format!(
                "too many tenants, cross-tenant query not allowed for more than {} tenants",
                self.max_tenants
            ));
        }
        Ok(tenants)
    }
}

impl FederatedMergeQuerier {
    fn upstream_searcher(&self) -> Result<&dyn mimir_storage::lazyquery::SearchQuerier, String> {
        self.upstream
            .as_search_querier()
            .ok_or_else(|| "upstream does not support search".to_string())
    }

    fn upstream_search_label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        id: &str,
        params: Option<&mimir_storage::lazyquery::SearchParams>,
        hints: Option<&mimir_storage::lazyquery::SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
        match self.upstream_searcher() {
            Ok(s) => s.search_label_names(&with_tenant(ctx, id), params, hints, matchers),
            Err(err) => mimir_storage::lazyquery::new_err_search_result_set(err),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn upstream_search_label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        id: &str,
        name: &str,
        params: Option<&mimir_storage::lazyquery::SearchParams>,
        hints: Option<&mimir_storage::lazyquery::SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
        match self.upstream_searcher() {
            Ok(s) => s.search_label_values(&with_tenant(ctx, id), name, params, hints, matchers),
            Err(err) => mimir_storage::lazyquery::new_err_search_result_set(err),
        }
    }

    fn upstream_fetch_metric_metadata(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        id: &str,
        names: &[String],
    ) -> Result<std::collections::BTreeMap<String, mimir_proto::cortexpb::MetricMetadata>, String>
    {
        self.upstream
            .as_metadata_fetcher()
            .ok_or_else(|| "upstream does not support metric metadata fetch".to_string())?
            .fetch_metric_metadata(&with_tenant(ctx, id), names, &[])
    }
}

fn with_tenant(ctx: &mimir_storage::lazyquery::Context, id: &str) -> mimir_storage::lazyquery::Context {
    let mut sub_ctx = ctx.clone();
    sub_ctx.tenant_id = Some(id.to_string());
    sub_ctx
}

/// searchSyntheticIDs over the lazyquery search types.
fn search_synthetic_ids_set(
    ids: &[String],
    matched_ids: &std::collections::BTreeSet<String>,
    params: Option<&mimir_storage::lazyquery::SearchParams>,
    hints: Option<&mimir_storage::lazyquery::SearchHints>,
) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
    use mimir_storage::lazyquery::SearchOrdering;
    use mimir_tsdb::search::SearchOrdering as TsdbOrdering;
    let params = crate::blocks_store_queryable::search_params_to_streaming_params(params);
    let hints = SearchHints {
        order_by: match hints.map(|h| h.order_by).unwrap_or_default() {
            SearchOrdering::ValueAsc => TsdbOrdering::ValueAsc,
            SearchOrdering::ValueDesc => TsdbOrdering::ValueDesc,
            SearchOrdering::ScoreDesc => TsdbOrdering::ScoreDesc,
        },
        limit: hints.map(|h| h.limit).unwrap_or(0),
    };
    let mut set = search_synthetic_ids(ids, matched_ids, params.as_ref(), &hints);
    let mut results = Vec::new();
    while set.next() {
        let r = set.at();
        results.push(mimir_storage::lazyquery::SearchResult {
            value: r.value,
            score: r.score,
            metadata: None,
        });
    }
    let err = set.err();
    let _ = set.close();
    Box::new(mimir_storage::lazyquery::VecSearchResultSet::new(
        results,
        mimir_storage::series::Annotations::new(),
        err,
    ))
}

impl mimir_storage::lazyquery::SearchQuerier for FederatedMergeQuerier {
    fn search_label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        params: Option<&mimir_storage::lazyquery::SearchParams>,
        hints: Option<&mimir_storage::lazyquery::SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
        let ids = match self.resolve_tenants(ctx) {
            Ok(ids) => ids,
            Err(err) => return mimir_storage::lazyquery::new_err_search_result_set(err),
        };
        if self.bypass_single_tenant && ids.len() == 1 {
            return self.upstream_search_label_names(ctx, &ids[0], params, hints, matchers);
        }
        let (jobs, filtered) =
            super::tenant::tenant_jobs_for_search(&self.id_label_name, &ids, matchers);
        if jobs.len() == 1 {
            return self.upstream_search_label_names(ctx, &jobs[0], params, hints, &filtered);
        }
        let sets = jobs
            .iter()
            .map(|id| self.upstream_search_label_names(ctx, id, params, hints, &filtered))
            .collect();
        mimir_storage::lazyquery::merge_search_result_sets(sets, hints)
    }

    fn search_label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        name: &str,
        params: Option<&mimir_storage::lazyquery::SearchParams>,
        hints: Option<&mimir_storage::lazyquery::SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
        let ids = match self.resolve_tenants(ctx) {
            Ok(ids) => ids,
            Err(err) => return mimir_storage::lazyquery::new_err_search_result_set(err),
        };
        if self.bypass_single_tenant && ids.len() == 1 {
            return self.upstream_search_label_values(ctx, &ids[0], name, params, hints, matchers);
        }
        if name == self.id_label_name {
            let (matched, _) =
                super::filter_values_by_matchers(&self.id_label_name, &ids, matchers);
            return search_synthetic_ids_set(&ids, &matched, params, hints);
        }
        let retained = format!("{}{}", super::RETAIN_EXISTING_PREFIX, self.id_label_name);
        let name = if name == retained { self.id_label_name.as_str() } else { name };
        let (jobs, filtered) =
            super::tenant::tenant_jobs_for_search(&self.id_label_name, &ids, matchers);
        if jobs.len() == 1 {
            return self.upstream_search_label_values(ctx, &jobs[0], name, params, hints, &filtered);
        }
        let sets = jobs
            .iter()
            .map(|id| self.upstream_search_label_values(ctx, id, name, params, hints, &filtered))
            .collect();
        mimir_storage::lazyquery::merge_search_result_sets(sets, hints)
    }
}

impl mimir_storage::lazyquery::MetricMetadataFetcher for FederatedMergeQuerier {
    fn fetch_metric_metadata(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<std::collections::BTreeMap<String, mimir_proto::cortexpb::MetricMetadata>, String>
    {
        use super::TenantResolver;
        let tenant_ctx = match ctx.tenant_id.as_deref() {
            Some(id) => TenantContext::new(id),
            None => TenantContext::default(),
        };
        let ids = self
            .resolver
            .tenant_ids(&tenant_ctx)
            .map_err(|err| err.to_string())?;
        let mut jobs = super::labels::metadata_tenant_jobs(&self.id_label_name, &ids, matcher_sets);
        jobs.sort();
        if jobs.len() == 1 {
            return self.upstream_fetch_metric_metadata(ctx, &jobs[0], names);
        }
        let mut out = std::collections::BTreeMap::new();
        for id in &jobs {
            let Ok(per_tenant) = self.upstream_fetch_metric_metadata(ctx, id, names) else {
                continue;
            };
            for (name, md) in per_tenant {
                out.entry(name).or_insert(md);
            }
        }
        Ok(out)
    }
}

impl mimir_storage::lazyquery::Querier for FederatedMergeQuerier {
    fn as_search_querier(&self) -> Option<&dyn mimir_storage::lazyquery::SearchQuerier> {
        Some(self)
    }

    fn as_metadata_fetcher(&self) -> Option<&dyn mimir_storage::lazyquery::MetricMetadataFetcher> {
        Some(self)
    }

    fn select(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        sort_series: bool,
        hints: Option<&mimir_storage::lazyquery::SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        let tenants = match self.resolve_tenants(ctx) {
            Ok(tenants) => tenants,
            Err(err) => return Box::new(FederatedErrSeriesSet(err)),
        };
        if self.bypasses(&tenants) {
            return self.upstream.select(ctx, sort_series, hints, matchers);
        }
        let (matched, rewritten) =
            super::filter_values_by_matchers(&self.id_label_name, &tenants, matchers);
        let mut merged_series: Vec<std::sync::Arc<dyn mimir_storage::series::Series>> = Vec::new();
        let mut warnings = mimir_storage::series::Annotations::new();
        let mut first_err = None;
        for tenant in tenants {
            if !matched.contains(&tenant) {
                continue;
            }
            let mut sub_ctx = ctx.clone();
            sub_ctx.tenant_id = Some(tenant.clone());
            let mut set = self.upstream.select(&sub_ctx, sort_series, hints, &rewritten);
            while set.next() {
                if let Some(series) = set.at() {
                    let updated_labels = super::set_labels_retain_existing(
                        &series.labels(),
                        &[Label::new(&self.id_label_name, &tenant)],
                    );
                    merged_series.push(std::sync::Arc::new(FederatedStorageSeries {
                        inner: series,
                        labels: updated_labels,
                    }));
                }
            }
            if first_err.is_none() {
                if let Some(err) = set.err() {
                    first_err = Some(format!(
                        "error querying {} {}: {}",
                        super::labels::rewrite_label_name(&self.id_label_name),
                        tenant,
                        err
                    ));
                }
            }
            warnings.merge(&set.warnings());
        }
        if let Some(err) = first_err {
            return Box::new(FederatedErrSeriesSet(err));
        }
        merged_series.sort_by_key(|s| s.labels());
        let set = mimir_storage::series::ConcreteSeriesSet::from_sorted_series(merged_series);
        Box::new(FederatedStorageSeriesSet {
            inner: set,
            warnings,
        })
    }

    fn label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        name: &str,
        hints: Option<&mimir_storage::lazyquery::LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, mimir_storage::series::Annotations), String> {
        let tenants = self.resolve_tenants(ctx)?;
        if self.bypasses(&tenants) {
            return self.upstream.label_values(ctx, name, hints, matchers);
        }
        let (matched, rewritten) =
            super::filter_values_by_matchers(&self.id_label_name, &tenants, matchers);
        if name == self.id_label_name {
            let label_values: Vec<String> = tenants
                .into_iter()
                .filter(|id| matched.contains(id))
                .collect();
            return Ok((label_values, mimir_storage::series::Annotations::new()));
        }
        let retained = format!("{}{}", super::RETAIN_EXISTING_PREFIX, self.id_label_name);
        let query_name = if name == retained {
            self.id_label_name.as_str()
        } else {
            name
        };
        let active: Vec<String> = tenants
            .into_iter()
            .filter(|id| matched.contains(id))
            .collect();
        let mut all_warnings = mimir_storage::series::Annotations::new();
        let (values, _) = merge_distinct_string_slice_with_tenants(&active, |tenant| {
            let mut sub_ctx = ctx.clone();
            sub_ctx.tenant_id = Some(tenant.to_string());
            let (vals, w) = self
                .upstream
                .label_values(&sub_ctx, query_name, hints, &rewritten)?;
            all_warnings.merge(&w);
            Ok((vals, Vec::new()))
        })?;
        Ok((values, all_warnings))
    }

    fn label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        hints: Option<&mimir_storage::lazyquery::LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, mimir_storage::series::Annotations), String> {
        let tenants = self.resolve_tenants(ctx)?;
        if self.bypasses(&tenants) {
            return self.upstream.label_names(ctx, hints, matchers);
        }
        let (matched, rewritten) =
            super::filter_values_by_matchers(&self.id_label_name, &tenants, matchers);
        let active: Vec<String> = tenants
            .into_iter()
            .filter(|id| matched.contains(id))
            .collect();
        let mut all_warnings = mimir_storage::series::Annotations::new();
        let (mut names, _) = merge_distinct_string_slice_with_tenants(&active, |tenant| {
            let mut sub_ctx = ctx.clone();
            sub_ctx.tenant_id = Some(tenant.to_string());
            let (vals, w) = self.upstream.label_names(&sub_ctx, hints, &rewritten)?;
            all_warnings.merge(&w);
            Ok((vals, Vec::new()))
        })?;
        if !names.is_empty() && !names.iter().any(|n| n == &self.id_label_name) {
            names.push(self.id_label_name.clone());
            names.sort();
        }
        Ok((names, all_warnings))
    }

    fn close(&self) -> Result<(), String> {
        self.upstream.close()
    }
}

struct FederatedStorageSeries {
    inner: std::sync::Arc<dyn mimir_storage::series::Series>,
    labels: mimir_storage::series::Labels,
}

impl mimir_storage::series::Series for FederatedStorageSeries {
    fn labels(&self) -> mimir_storage::series::Labels {
        self.labels.clone()
    }

    fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
        self.inner.iterator()
    }
}

struct FederatedStorageSeriesSet {
    inner: mimir_storage::series::ConcreteSeriesSet,
    warnings: mimir_storage::series::Annotations,
}

impl mimir_storage::series::SeriesSet for FederatedStorageSeriesSet {
    fn next(&mut self) -> bool {
        self.inner.next()
    }

    fn at(&mut self) -> Option<std::sync::Arc<dyn mimir_storage::series::Series>> {
        self.inner.at()
    }

    fn err(&self) -> Option<String> {
        self.inner.err()
    }

    fn warnings(&self) -> mimir_storage::series::Annotations {
        self.warnings.clone()
    }
}


struct FederatedErrSeriesSet(String);

impl mimir_storage::series::SeriesSet for FederatedErrSeriesSet {
    fn next(&mut self) -> bool {
        false
    }

    fn at(&mut self) -> Option<std::sync::Arc<dyn mimir_storage::series::Series>> {
        None
    }

    fn err(&self) -> Option<String> {
        Some(self.0.clone())
    }

    fn warnings(&self) -> mimir_storage::series::Annotations {
        mimir_storage::series::Annotations::new()
    }
}
