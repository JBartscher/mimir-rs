//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding.

pub mod astmapper;
pub mod avg;
pub mod cardinality_estimation;
pub mod concat;
pub mod optimization_pass;

pub use astmapper::{
    can_parallelize, concat_function, shard_label_value, ConcatSquasher, QueryShardSummer,
    ShardingAnalyzer, Squasher, AVG_FUNCTION_NAME, CONCAT_FUNCTION_NAME, SHARD_LABEL,
};
pub use avg::ShardedAvg;
pub use cardinality_estimation::{
    collect_selector_time_ranges, selector_cardinality_cache_keys, selector_string,
    selector_string_without_sharding_matcher, CacheCardinalityEstimator,
    new_cardinality_estimation_metrics, CardinalityEstimationConfig,
    CardinalityEstimationPrometheusMetrics, CardinalityEstimator, CardinalityStoringPostProcessor,
    RequestHintsCardinalityEstimator, SelectorCardinality, StatsLabelMatcher,
};
pub use concat::Concat;
pub use optimization_pass::{
    CardinalityEstimator as ShardingCardinalityEstimator, EstimatedSeriesCount, OptimizationPass,
    ShardingLimits,
};
