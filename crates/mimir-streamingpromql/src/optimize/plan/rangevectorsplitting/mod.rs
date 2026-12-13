//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting.

pub mod cache;
pub mod duplicates;
pub mod functions;
pub mod materializer;
pub mod optimization_pass;
pub mod planning;
pub mod ranges;
pub mod split_operator;

pub use functions::{split_function, SplitFunction};
pub use materializer::{splitting_cache_key, Materializer};
pub use optimization_pass::OptimizationPass;
pub use ranges::{
    calculate_inner_time_range, compute_block_aligned_start, compute_split_ranges,
    new_ooo_cacheability_checker, CacheabilityChecker, Range,
};
pub use split_operator::ResultGetter;
