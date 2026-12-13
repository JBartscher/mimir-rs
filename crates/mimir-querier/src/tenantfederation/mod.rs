//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/.

pub mod merge_exemplar_queryable;
pub mod merge_metadata;
pub mod merge_queryable;
pub mod tracing_hooks;

pub use merge_exemplar_queryable::*;
pub use merge_metadata::*;
pub use merge_queryable::{
    default_multi_tenant_select_func, merge_distinct_string_slice_with_tenants, AddLabelsSeriesSet,
    ErrorSeriesSet, MergeQuerier, MergeQuerierUpstream, MergeSeriesSet, MetricMetadataMap,
    MultiTenantSelectFunc, SelectMergeQuerier, UpstreamQuerier, UpstreamQueryable,
};

mod labels;
mod resolver;
mod search;
mod tenant;

pub use labels::*;
pub use resolver::*;
pub use search::*;
pub use tenant::*;

pub const DEFAULT_TENANT_LABEL: &str = "__tenant_id__";
pub const RETAIN_EXISTING_PREFIX: &str = "original_";
pub const DEFAULT_CONCURRENCY: usize = 16;
pub const DEFAULT_MAX_TENANTS: usize = 0;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Config {
    pub enabled: bool,
    pub max_concurrent: usize,
    pub max_tenants: usize,
}
