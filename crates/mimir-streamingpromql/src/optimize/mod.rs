//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize.

pub mod ast;
pub mod inspect;
pub mod plan;

use crate::optimize::plan::{QueryPlan, QueryPlanOptimizationPass, QueryPlanVersion};

pub trait AstOptimizationPass: Send + Sync {
    fn name(&self) -> &str;
    fn apply(&mut self, expression: String) -> Result<String, String>;
}

pub fn apply_passes(
    mut plan: QueryPlan,
    passes: &mut [&mut dyn QueryPlanOptimizationPass],
    max_version: QueryPlanVersion,
) -> Result<QueryPlan, String> {
    for pass in passes {
        plan = pass.apply(plan, max_version)?;
    }
    Ok(plan)
}
