//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache: the
//! TimeRangeSplit and Cache planning nodes, their materializers and operators, and the
//! optimization pass that inserts them.

pub(crate) mod cache_operator;
mod merge_series_metadata;
mod metrics;
mod node;
mod optimization_pass;
mod split_operator;

pub use cache_operator::{
    calculate_last_step_aligned_point, go_truncate_ms, prepare_cache_operators, CacheOperator,
    CachePrefixGenerator, LimitsProvider, TimeNow, CACHE_VERSION,
    WRITE_CACHE_BEFORE_FINISHED_READING_ERROR,
};
pub use metrics::{
    new_query_result_cache_attempted_counter, new_query_result_cache_skipped_counter,
    new_split_queries_counter, new_split_requests_counter, ResultsCacheMetrics,
    NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE, NOT_CACHABLE_REASON_TOO_NEW,
    NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE,
};
pub use node::{
    next_interval_boundary, node_factories, register_split_and_cache_materializers, Cache,
    CacheMaterializer, CacheMaterializerOptions, TimeRangeSplit, TimeRangeSplitMaterializer,
};
pub use optimization_pass::OptimizationPass;
pub use split_operator::{SplitRange, TimeRangeSplitOperator};
