//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/optimization_pass.go.

use crate::optimize::plan::model::{QueryPlan, QueryPlanVersion};
use crate::optimize::plan::node::{FunctionCall, PlanNode, SplitFunctionCall};
use crate::optimize::plan::QueryPlanOptimizationPass;

pub const NOT_APPLIED_RANGE_QUERY: &str = "range_query";
pub const NOT_APPLIED_UNSUPPORTED_FUNCTION: &str = "unsupported_function";
pub const NOT_APPLIED_UNSUPPORTED_INNER_NODE: &str = "unsupported_inner_node";
pub const NOT_APPLIED_SUBQUERY_SPINOFF: &str = "subquery_spinoff";
pub const NOT_APPLIED_TOO_SHORT_INTERVAL: &str = "too_short_interval";

#[derive(Clone, Debug, Default)]
pub struct OptimizationPass {
    pub split_interval_ms: i64,
    pub enable_subquery_splitting: bool,
    pub split_nodes_introduced: u64,
    pub function_nodes_inspected: u64,
    pub function_nodes_unsplit: Vec<String>,
}

impl OptimizationPass {
    pub fn new(split_interval_ms: i64, enable_subquery_splitting: bool) -> Self {
        Self {
            split_interval_ms,
            enable_subquery_splitting,
            ..Default::default()
        }
    }

    fn wrap(
        &mut self,
        node: &mut PlanNode,
        time_range: &crate::types::QueryTimeRange,
        enable_subquery_splitting: bool,
    ) -> Result<(), String> {
        if matches!(node, PlanNode::Subquery(_)) {
            return Ok(());
        }
        if let PlanNode::FunctionCall(call) = node {
            self.function_nodes_inspected += 1;
            let mut replacement = None;
            let reason = self.try_split_function(
                call,
                time_range,
                enable_subquery_splitting,
                &mut replacement,
            )?;
            if let Some(reason) = reason {
                self.function_nodes_unsplit.push(reason);
            } else if let Some(replacement) = replacement {
                self.split_nodes_introduced += 1;
                *node = replacement;
                return Ok(());
            }
        }
        for idx in 0..node.child_count() {
            if let Some(child) = node.child_mut(idx) {
                self.wrap(child, time_range, enable_subquery_splitting)?;
            }
        }
        Ok(())
    }

    fn try_split_function(
        &self,
        call: &FunctionCall,
        time_range: &crate::types::QueryTimeRange,
        enable_subquery_splitting: bool,
        replacement: &mut Option<PlanNode>,
    ) -> Result<Option<String>, String> {
        if !time_range.is_instant {
            return Ok(Some(NOT_APPLIED_RANGE_QUERY.to_string()));
        }
        if super::functions::split_function(call.function).is_none() {
            return Ok(Some(NOT_APPLIED_UNSUPPORTED_FUNCTION.to_string()));
        }
        if call.args.len() != 1 {
            return Err("function child count is not 1".to_string());
        }
        let inner = &call.args[0];
        if !crate::optimize::plan::node::is_splittable(inner) {
            return Ok(Some(NOT_APPLIED_UNSUPPORTED_INNER_NODE.to_string()));
        }
        let is_subquery = matches!(inner, PlanNode::Subquery(_));
        if is_subquery && !enable_subquery_splitting {
            return Ok(Some(NOT_APPLIED_UNSUPPORTED_INNER_NODE.to_string()));
        }
        if let PlanNode::MatrixSelector(matrix) = inner {
            let is_spun_off = matrix.matchers.iter().any(|matcher| {
                matcher.name == crate::optimize::plan::model::METRIC_NAME_LABEL
                    && matcher.match_type == crate::optimize::plan::model::MatcherType::Equal
                    && matcher.value == "__subquery_spinoff__"
            });
            if is_spun_off {
                return Ok(Some(NOT_APPLIED_SUBQUERY_SPINOFF.to_string()));
            }
        }
        if is_subquery && contains_evaluation_root(inner) {
            return Ok(Some(NOT_APPLIED_SUBQUERY_SPINOFF.to_string()));
        }
        let Some(params) = crate::optimize::plan::node::range_params_from(inner) else {
            return Err("time range params not specified".to_string());
        };
        if !params.is_set {
            return Err("time range params not specified".to_string());
        }
        if params.range_ms <= self.split_interval_ms {
            return Ok(Some(NOT_APPLIED_TOO_SHORT_INTERVAL.to_string()));
        }
        *replacement = Some(PlanNode::SplitFunctionCall(SplitFunctionCall {
            inner: Box::new(PlanNode::FunctionCall(call.clone())),
            ranges: Vec::new(),
            split_interval_ms: self.split_interval_ms,
            cache_key: Vec::new(),
        }));
        Ok(None)
    }
}

fn contains_evaluation_root(node: &PlanNode) -> bool {
    if matches!(node, PlanNode::EvaluationRoot(_)) {
        return true;
    }
    (0..node.child_count()).any(|idx| node.child(idx).is_some_and(contains_evaluation_root))
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        "Range vector splitting"
    }

    fn apply(
        &mut self,
        mut plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        if maximum_supported_query_plan_version < QueryPlanVersion::V18 {
            return Ok(plan);
        }
        let enable_subquery_splitting = self.enable_subquery_splitting
            && maximum_supported_query_plan_version >= QueryPlanVersion::V21;
        let time_range = plan.parameters.time_range;
        self.wrap(&mut plan.root, &time_range, enable_subquery_splitting)?;
        Ok(plan)
    }
}
