//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting:
//! the SplitFunctionCall planning node, its materializer and operator, the split functions, the
//! intermediate results cache and the optimization pass that inserts the node.

pub mod avg_function;
pub mod cache;
pub mod functions;
pub mod node;
pub mod operator;
pub mod optimization_pass;
pub mod ranges;
pub mod rate_functions;

pub use cache::{CacheFactory, CacheStats, LimitsProvider, SplitCodec};
pub use functions::{is_split_function, split_operator_factory};
pub use node::{node_factories, splitting_cache_key, Materializer, SplitFunctionCall, TimeNow};
pub use optimization_pass::OptimizationPass;
pub use ranges::Range;
