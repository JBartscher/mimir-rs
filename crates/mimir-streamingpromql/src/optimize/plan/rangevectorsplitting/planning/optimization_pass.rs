//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/optimization_pass.go.

use std::collections::HashMap;
use std::time::Duration;

use super::functions::is_split_function;
use super::node::SplitFunctionCall;
use crate::operators::functions::Function;
use crate::planning::core::{EvaluationRoot, FunctionCall, MatrixSelector, Subquery};
use crate::planning::{
    as_split_node, children_iter, Node, QueryContext, QueryPlan, QueryPlanOptimizationPass,
    QueryPlanVersion, QUERY_PLAN_V18, QUERY_PLAN_V21,
};
use crate::types::QueryTimeRange;

pub struct OptimizationPass {
    split_interval: Duration,
    enable_subquery_splitting: bool,
    split_nodes_introduced: prometheus::Counter,
    function_nodes_inspected: prometheus::Counter,
    function_nodes_unsplit: prometheus::CounterVec,
}

impl OptimizationPass {
    pub fn new(
        split_interval: Duration,
        enable_subquery_splitting: bool,
        registry: Option<&prometheus::Registry>,
        const_labels: &HashMap<String, String>,
    ) -> Result<Self, String> {
        let opts = |name: &str, help: &str| {
            prometheus::Opts::new(name, help).const_labels(const_labels.clone())
        };
        let split_nodes_introduced = prometheus::Counter::with_opts(opts(
            "cortex_mimir_query_engine_range_vector_splitting_nodes_introduced_total",
            "Total number of SplitFunctionCall nodes introduced by the range vector splitting optimization pass.",
        ))
        .map_err(|e| e.to_string())?;
        let function_nodes_inspected = prometheus::Counter::with_opts(opts(
            "cortex_mimir_query_engine_range_vector_splitting_function_nodes_inspected_total",
            "Total number of function nodes inspected by range vector splitting to decide whether to split.",
        ))
        .map_err(|e| e.to_string())?;
        let function_nodes_unsplit = prometheus::CounterVec::new(
            opts(
                "cortex_mimir_query_engine_range_vector_splitting_function_nodes_unsplit_total",
                "Total number of function nodes inspected by range vector splitting but not split.",
            ),
            &["reason"],
        )
        .map_err(|e| e.to_string())?;
        if let Some(registry) = registry {
            for collector in [
                Box::new(split_nodes_introduced.clone()) as Box<dyn prometheus::core::Collector>,
                Box::new(function_nodes_inspected.clone()),
                Box::new(function_nodes_unsplit.clone()),
            ] {
                registry.register(collector).map_err(|e| e.to_string())?;
            }
        }
        Ok(Self {
            split_interval,
            enable_subquery_splitting,
            split_nodes_introduced,
            function_nodes_inspected,
            function_nodes_unsplit,
        })
    }

    fn wrap_split_range_vector_functions(
        &self,
        mut node: Box<dyn Node>,
        time_range: QueryTimeRange,
        enable_subquery_splitting: bool,
    ) -> Result<(Box<dyn Node>, bool), String> {
        // Range vectors inside subqueries create a range query context, which isn't supported yet.
        if node.as_any().is::<Subquery>() {
            return Ok((node, false));
        }

        if let Some(function_call) = node.as_any().downcast_ref::<FunctionCall>() {
            self.function_nodes_inspected.inc();
            match self.try_split_function(function_call, time_range, enable_subquery_splitting) {
                Err(err) => {
                    self.function_nodes_unsplit
                        .with_label_values(&["error"])
                        .inc();
                    return Err(err);
                }
                Ok(Err(reason)) => {
                    tracing::debug!(
                        function = %function_name(function_call),
                        reason,
                        "range vector splitting not applied to function"
                    );
                    self.function_nodes_unsplit
                        .with_label_values(&[reason])
                        .inc();
                }
                Ok(Ok(wrapped)) => {
                    tracing::debug!(
                        function = %function_name(function_call),
                        "range vector splitting applied to function"
                    );
                    self.split_nodes_introduced.inc();
                    return Ok((wrapped, true));
                }
            }
        }

        let mut changed = false;
        for idx in 0..node.child_count() {
            let Some(child) = node.child(idx) else {
                continue;
            };
            let (new_child, child_changed) = self.wrap_split_range_vector_functions(
                child.clone_box(),
                time_range,
                enable_subquery_splitting,
            )?;
            if child_changed {
                node.replace_child(idx, new_child)?;
                changed = true;
            }
        }
        Ok((node, changed))
    }

    /// Go `trySplitFunction`: `Ok(Err(reason))` when splitting does not apply.
    fn try_split_function(
        &self,
        function_call: &FunctionCall,
        time_range: QueryTimeRange,
        enable_subquery_splitting: bool,
    ) -> Result<Result<Box<dyn Node>, &'static str>, String> {
        if !time_range.is_instant {
            return Ok(Err("range_query"));
        }
        if !Function::from_i32(function_call.details.function).is_some_and(is_split_function) {
            return Ok(Err("unsupported_function"));
        }
        if function_call.child_count() != 1 {
            return Err("function child count is not 1".to_string());
        }
        let child = function_call
            .child(0)
            .ok_or_else(|| "function child count is not 1".to_string())?;
        let Some(inner) = as_split_node(child) else {
            return Ok(Err("unsupported_inner_node"));
        };
        let is_subquery = child.as_any().is::<Subquery>();
        if is_subquery && !enable_subquery_splitting {
            return Ok(Err("unsupported_inner_node"));
        }
        if !inner.is_splittable() {
            return Ok(Err("unsupported_inner_node"));
        }
        if let Some(matrix_selector) = child.as_any().downcast_ref::<MatrixSelector>() {
            if is_spun_off(matrix_selector) {
                return Ok(Err("subquery_spinoff"));
            }
        }
        if is_subquery && contains_evaluation_root(child) {
            return Ok(Err("subquery_spinoff"));
        }
        let params = inner.get_range_params();
        if !params.is_set {
            return Err("time range params not specified".to_string());
        }
        if params.range.as_millis() <= self.split_interval.as_millis() {
            return Ok(Err("too_short_interval"));
        }
        Ok(Ok(Box::new(SplitFunctionCall::new(Box::new(
            function_call.clone(),
        )))))
    }
}

fn function_name(function_call: &FunctionCall) -> String {
    Function::from_i32(function_call.details.function)
        .map(Function::promql_name)
        .unwrap_or_default()
}

/// Go `optimize.IsSpunOff`.
fn is_spun_off(selector: &MatrixSelector) -> bool {
    selector.details.matchers.iter().any(|m| {
        m.name == "__name__"
            && m.r#type == 0
            && m.value == crate::optimize::ast::sharding::astmapper::SUBQUERY_SPINOFF_METRIC_NAME
    })
}

fn contains_evaluation_root(node: &dyn Node) -> bool {
    node.as_any().is::<EvaluationRoot>() || children_iter(node).any(contains_evaluation_root)
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        "Range vector splitting"
    }

    fn apply(
        &self,
        _ctx: Option<&QueryContext>,
        mut plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        if maximum_supported_query_plan_version < QUERY_PLAN_V18 {
            return Ok(plan);
        }
        // Splitting a subquery requires all queriers to support SplitFunctionCall nodes that wrap a
        // Subquery, which is only guaranteed from V21 onwards.
        let enable_subquery_splitting = self.enable_subquery_splitting
            && maximum_supported_query_plan_version >= QUERY_PLAN_V21;
        let time_range = plan
            .parameters
            .as_ref()
            .map(|p| p.time_range)
            .ok_or_else(|| "query plan has no parameters".to_string())?;
        let root = plan
            .root
            .take()
            .ok_or_else(|| "query plan has no root node".to_string())?;
        let (root, _) =
            self.wrap_split_range_vector_functions(root, time_range, enable_subquery_splitting)?;
        plan.root = Some(root);
        Ok(plan)
    }
}
