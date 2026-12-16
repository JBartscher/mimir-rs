//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass.go.

use std::collections::{HashMap, HashSet};

use mimir_proto::streamingpromqlpb::functions::Function;

use super::{go_type_name, RemoteExecutionConsumer, RemoteExecutionGroup};
use crate::optimize::inspect::inspect_node_selectors;
use crate::planning::core::{EvaluationRoot, FunctionCall, MatrixSelector, VectorSelector};
use crate::planning::graph::{NodeRef, PlanGraph};
use crate::planning::{
    Node, NodeType, QueryContext, QueryPlan, QueryPlanOptimizationPass, QueryPlanVersion,
    QUERY_PLAN_V3,
};
use crate::types::QueryTimeRange;

/// Identifies subplans of the query plan that can be executed remotely.
#[derive(Clone, Copy, Debug, Default)]
pub struct OptimizationPass;

impl OptimizationPass {
    pub fn new() -> Self {
        Self
    }

    pub fn apply_to_plan(
        &self,
        mut plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        let Some(root) = plan.root.take() else {
            return Ok(plan);
        };
        let inspect_result = inspect_node_selectors(root.as_ref());
        if !inspect_result.has_selectors || inspect_result.is_rewritten_by_middleware {
            plan.root = Some(root);
            return Ok(plan);
        }

        let time_range = plan
            .parameters
            .as_ref()
            .map(|p| p.time_range)
            .unwrap_or_default();
        let (graph, root_ref) = PlanGraph::from_tree(root.as_ref());
        let mut pass = Pass {
            graph,
            groups: (maximum_supported_query_plan_version >= QUERY_PLAN_V3).then(HashMap::new),
        };

        let evaluation_roots = pass.collect_evaluation_roots(root_ref, time_range);
        let new_root = if !evaluation_roots.is_empty() {
            let have_multiple_roots = evaluation_roots.len() > 1;
            for (evaluation_root, root_time_range) in evaluation_roots {
                let inner = pass.graph.child(evaluation_root, 0);
                let new_inner = pass.apply_to_root_node_for_version(
                    inner,
                    have_multiple_roots,
                    maximum_supported_query_plan_version,
                    root_time_range,
                )?;
                pass.graph.replace_child(evaluation_root, 0, new_inner)?;
            }
            root_ref
        } else {
            pass.apply_to_root_node_for_version(
                root_ref,
                false,
                maximum_supported_query_plan_version,
                time_range,
            )?
        };
        plan.root = Some(pass.graph.subtree(new_root)?);
        Ok(plan)
    }
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        "Remote execution"
    }

    fn apply(
        &self,
        _ctx: Option<&QueryContext>,
        plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        self.apply_to_plan(plan, maximum_supported_query_plan_version)
    }
}

struct Pass {
    graph: PlanGraph,
    /// Go `remoteExecutionGroupSet`, keyed by selector; None when multi-node groups are not
    /// supported.
    groups: Option<HashMap<NodeRef, NodeRef>>,
}

impl Pass {
    fn collect_evaluation_roots(
        &self,
        root: NodeRef,
        time_range: QueryTimeRange,
    ) -> Vec<(NodeRef, QueryTimeRange)> {
        let mut seen = HashSet::new();
        let mut roots = Vec::new();
        self.collect(root, time_range, &mut seen, &mut roots);
        roots
    }

    fn collect(
        &self,
        node: NodeRef,
        time_range: QueryTimeRange,
        seen: &mut HashSet<NodeRef>,
        roots: &mut Vec<(NodeRef, QueryTimeRange)>,
    ) {
        let n = self.graph.node(node);
        if n.as_any().is::<EvaluationRoot>() {
            if seen.insert(node) {
                roots.push((node, n.children_time_range(time_range)));
            }
            return;
        }
        let child_time_range = n.children_time_range(time_range);
        for child in self.graph.children(node).to_vec() {
            self.collect(child, child_time_range, seen, roots);
        }
    }

    fn minimum_required_plan_version(
        &self,
        node: NodeRef,
        time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        let n = self.graph.node(node);
        let mut max_version = if n.node_type() == NodeType::RemoteExecGroup {
            if self.graph.child_count(node) > 1 {
                QUERY_PLAN_V3
            } else {
                QueryPlanVersion::default()
            }
        } else {
            n.minimum_required_plan_version(time_range)?
        };
        let child_time_range = n.children_time_range(time_range);
        for child in self.graph.children(node) {
            max_version =
                max_version.max(self.minimum_required_plan_version(*child, child_time_range)?);
        }
        Ok(max_version)
    }

    fn apply_to_root_node_for_version(
        &mut self,
        root: NodeRef,
        eager_load: bool,
        maximum_supported_query_plan_version: QueryPlanVersion,
        time_range: QueryTimeRange,
    ) -> Result<NodeRef, String> {
        let required_version = self
            .minimum_required_plan_version(root, time_range)
            .map_err(|err| {
                format!("determine the minimum plan version for remote execution: {err}")
            })?;
        if required_version <= maximum_supported_query_plan_version {
            return self.apply_to_root_node(root, eager_load);
        }
        self.wrap_compatible_descendants(
            root,
            eager_load,
            maximum_supported_query_plan_version,
            time_range,
        )?;
        Ok(root)
    }

    fn wrap_compatible_descendants(
        &mut self,
        node: NodeRef,
        eager_load: bool,
        maximum_supported_query_plan_version: QueryPlanVersion,
        time_range: QueryTimeRange,
    ) -> Result<(), String> {
        let n = self.graph.node(node);
        let child_time_range = n.children_time_range(time_range);
        let child_eager_load = eager_load || is_splitting_node(n) || is_sharding_concat_node(n);

        for idx in 0..self.graph.child_count(node) {
            let child = self.graph.child(node, idx);
            if self
                .graph
                .node(child)
                .as_any()
                .is::<RemoteExecutionConsumer>()
            {
                continue;
            }
            if !inspect_node_selectors(self.graph.subtree(child)?.as_ref()).has_selectors {
                continue;
            }
            let wrapped_child = self
                .apply_to_root_node_for_version(
                    child,
                    child_eager_load,
                    maximum_supported_query_plan_version,
                    child_time_range,
                )
                .map_err(|err| format!("place a compatible remote execution subtree: {err}"))?;
            self.graph
                .replace_child(node, idx, wrapped_child)
                .map_err(|err| format!("replace a compatible remote execution subtree: {err}"))?;
        }
        Ok(())
    }

    /// If the expression beneath the root is sharded, each sharded leg is wrapped in a remote
    /// execution group. Otherwise the entire child is wrapped, beneath any splitting and caching
    /// nodes, which run on the query-frontend.
    fn apply_to_root_node(
        &mut self,
        root: NodeRef,
        mut eager_load: bool,
    ) -> Result<NodeRef, String> {
        if self.wrap_sharded_expressions(root)? {
            return Ok(root);
        }

        let mut child = root;
        let mut parent = None;
        while is_splitting_or_caching_node(self.graph.node(child)) {
            eager_load = eager_load || is_splitting_node(self.graph.node(child));
            parent = Some(child);
            child = self.graph.child(child, 0);
        }

        let wrapped_child = self.wrap_in_remote_execution_node(child, eager_load)?;
        let Some(parent) = parent else {
            return Ok(wrapped_child);
        };
        self.graph.replace_child(parent, 0, wrapped_child)?;
        Ok(root)
    }

    fn wrap_in_remote_execution_node(
        &mut self,
        child: NodeRef,
        eager_load: bool,
    ) -> Result<NodeRef, String> {
        let group = self.get_group_for_node(child, eager_load)?;
        self.graph.push_child(group, child);
        let node_index = (self.graph.child_count(group) - 1) as u64;

        let mut group_node = self
            .graph
            .node(group)
            .as_any()
            .downcast_ref::<RemoteExecutionGroup>()
            .ok_or("remote execution group is not a RemoteExecutionGroup")?
            .clone();
        group_node.nodes = self
            .graph
            .children(group)
            .to_vec()
            .into_iter()
            .map(|node| self.graph.subtree(node))
            .collect::<Result<_, _>>()?;
        self.graph.set_node(group, Box::new(group_node.clone()));

        let consumer = RemoteExecutionConsumer::new(node_index, group_node);
        Ok(self.graph.add(Box::new(consumer), vec![group]))
    }

    /// Wraps sharded legs in remote execution groups. Returns true if any node was wrapped.
    fn wrap_sharded_expressions(&mut self, node: NodeRef) -> Result<bool, String> {
        if is_sharding_concat_node(self.graph.node(node)) {
            self.wrap_sharded_concat(node)?;
            // Nested sharded expressions are not expected, so stop at the first one.
            return Ok(true);
        }

        let mut wrapped_any_child = false;
        for child in self.graph.children(node).to_vec() {
            let wrapped = self.wrap_sharded_expressions(child)?;
            wrapped_any_child = wrapped_any_child || wrapped;
        }
        Ok(wrapped_any_child)
    }

    fn wrap_sharded_concat(&mut self, call: NodeRef) -> Result<(), String> {
        if self.graph.child_count(call) == 0 {
            return Ok(());
        }
        let first = self.graph.child(call, 0);
        if self
            .graph
            .node(first)
            .as_any()
            .is::<RemoteExecutionConsumer>()
        {
            // Already wrapped: a duplicated sharded expression can be visited more than once.
            return Ok(());
        }
        for idx in 0..self.graph.child_count(call) {
            let child = self.graph.child(call, idx);
            let consumer = self.wrap_in_remote_execution_node(child, true)?;
            self.graph.replace_child(call, idx, consumer)?;
        }
        Ok(())
    }

    /// Go `remoteExecutionGroupSet.GetGroupForNode`: nodes that share a selector (through a
    /// Duplicate node, after common subexpression elimination) share a group.
    fn get_group_for_node(&mut self, node: NodeRef, eager_load: bool) -> Result<NodeRef, String> {
        if self.groups.is_none() {
            return Ok(self.create_group(eager_load));
        }
        let Some(selector) = self.find_selector(node) else {
            return Err(format!(
                "could not find selector for node of type {} (this is a bug)",
                go_type_name(self.graph.node(node))
            ));
        };
        if let Some(group) = self
            .groups
            .as_ref()
            .and_then(|groups| groups.get(&selector))
        {
            return Ok(*group);
        }
        let group = self.create_group(eager_load);
        if let Some(groups) = self.groups.as_mut() {
            groups.insert(selector, group);
        }
        Ok(group)
    }

    fn find_selector(&self, node: NodeRef) -> Option<NodeRef> {
        let n = self.graph.node(node);
        if n.as_any().is::<VectorSelector>() || n.as_any().is::<MatrixSelector>() {
            return Some(node);
        }
        self.graph
            .children(node)
            .iter()
            .find_map(|child| self.find_selector(*child))
    }

    fn create_group(&mut self, eager_load: bool) -> NodeRef {
        self.graph
            .add(Box::new(RemoteExecutionGroup::new(eager_load)), Vec::new())
    }
}

fn is_splitting_or_caching_node(node: &dyn Node) -> bool {
    is_splitting_node(node) || node.node_type() == NodeType::Cache
}

fn is_splitting_node(node: &dyn Node) -> bool {
    node.node_type() == NodeType::TimeRangeSplit
}

fn is_sharding_concat_node(node: &dyn Node) -> bool {
    node.as_any()
        .downcast_ref::<FunctionCall>()
        .is_some_and(|call| call.details.function == Function::FUNCTION_SHARDING_CONCAT as i32)
}
