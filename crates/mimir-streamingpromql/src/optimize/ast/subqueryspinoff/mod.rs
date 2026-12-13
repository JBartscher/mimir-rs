//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff.

pub mod optimization_pass;
pub mod wrapper;

pub use optimization_pass::{Limits, OptimizationPass, SpinOffOptions};
pub use wrapper::{evaluation_root_wrapper, EvaluationRootWrapper};
