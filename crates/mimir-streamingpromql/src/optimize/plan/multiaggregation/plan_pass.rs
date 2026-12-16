//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/multiaggregation/optimization_pass.go.

use std::collections::{HashMap, HashSet};

use mimir_proto::streamingpromqlpb::core::{
    AggregationOperation, LabelMatcher as LabelMatcherProto,
};
use mimir_proto::streamingpromqlpb::multiaggregation::MultiAggregationInstanceDetails;

use super::planning_nodes::{MultiAggregationGroup, MultiAggregationInstance};
use crate::optimize::plan::commonsubexpressionelimination::planning_nodes::{
    Duplicate, DuplicateFilter,
};
use crate::planning::core::{aggregation_operation_describe, AggregateExpression};
use crate::planning::graph::{NodeRef, PlanGraph};
use crate::planning::{
    QueryContext, QueryPlan, QueryPlanOptimizationPass, QueryPlanVersion, QUERY_PLAN_V15,
    QUERY_PLAN_V5, QUERY_PLAN_V8,
};

/// Go `multiaggregation.OptimizationPass`.
#[derive(Clone, Copy, Debug, Default)]
pub struct OptimizationPass;

struct AggregateOverDuplicate {
    aggregate: NodeRef,
    aggregate_parent: NodeRef,
    index_of_aggregate_in_parent: usize,
    filters: Vec<LabelMatcherProto>,
    subset_index: i64,
}

#[derive(Default)]
struct Candidates {
    ineligible: HashSet<NodeRef>,
    candidates: HashMap<NodeRef, Vec<AggregateOverDuplicate>>,
    order: Vec<NodeRef>,
}

impl OptimizationPass {
    pub fn new() -> Self {
        Self
    }

    pub fn apply_to_plan(
        &self,
        mut plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        if maximum_supported_query_plan_version < QUERY_PLAN_V5 {
            return Ok(plan);
        }
        let Some(root) = plan.root.take() else {
            return Ok(plan);
        };
        let filtering_supported = maximum_supported_query_plan_version >= QUERY_PLAN_V8;
        let (mut graph, root_ref) = PlanGraph::from_tree(root.as_ref());

        let mut found = Candidates::default();
        let mut path = Vec::new();
        walk(
            &graph,
            root_ref,
            &mut path,
            &mut found,
            filtering_supported,
            maximum_supported_query_plan_version,
        );

        let mut aggregate_nodes_replaced = 0usize;
        let mut duplicate_nodes_replaced = 0usize;
        for duplicate in &found.order {
            let Some(aggregates) = found.candidates.get(duplicate) else {
                continue;
            };
            duplicate_nodes_replaced += 1;
            replace_with_multi_aggregation(&mut graph, *duplicate, aggregates)?;
            aggregate_nodes_replaced += aggregates.len();
        }
        let duplicate_nodes_examined = duplicate_nodes_replaced + found.ineligible.len();

        crate::planning::metrics::with_optimization_pass_metrics(|m| {
            if let Some(counters) = &m.multi_aggregation {
                counters
                    .aggregation_nodes_replaced
                    .inc_by(aggregate_nodes_replaced as f64);
                counters
                    .duplicate_nodes_examined
                    .inc_by(duplicate_nodes_examined as f64);
                counters
                    .duplicate_nodes_replaced
                    .inc_by(duplicate_nodes_replaced as f64);
            }
        });

        plan.root = Some(if duplicate_nodes_replaced == 0 {
            root
        } else {
            graph.subtree(root_ref)?
        });
        Ok(plan)
    }
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        "Use multi-aggregation where possible"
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

fn supported_aggregate(
    graph: &PlanGraph,
    node: NodeRef,
    maximum_supported_query_plan_version: QueryPlanVersion,
) -> bool {
    graph
        .node(node)
        .as_any()
        .downcast_ref::<AggregateExpression>()
        .is_some_and(|aggregate| {
            is_supported_aggregation_operation(
                aggregate.details.op,
                maximum_supported_query_plan_version,
            )
            .unwrap_or(false)
        })
}

/// Go `optimize.Walk` with the pass's visitor: shared nodes are visited once per parent.
fn walk(
    graph: &PlanGraph,
    node: NodeRef,
    path: &mut Vec<NodeRef>,
    found: &mut Candidates,
    filtering_supported: bool,
    maximum_supported_query_plan_version: QueryPlanVersion,
) {
    let is_duplicate = graph.node(node).as_any().is::<Duplicate>();
    let already_ineligible = is_duplicate && found.ineligible.contains(&node);
    if is_duplicate && !already_ineligible {
        let mut parent = path.last().copied();
        if filtering_supported {
            if let Some(p) = parent {
                if graph.node(p).as_any().is::<DuplicateFilter>() {
                    parent = path.len().checked_sub(2).map(|idx| path[idx]);
                }
            }
        }
        let eligible = parent
            .is_some_and(|p| supported_aggregate(graph, p, maximum_supported_query_plan_version));
        if !eligible {
            found.ineligible.insert(node);
            found.candidates.remove(&node);
        }
    }

    for idx in 0..graph.child_count(node) {
        if already_ineligible {
            break;
        }
        let child = graph.child(node, idx);
        if !supported_aggregate(graph, child, maximum_supported_query_plan_version) {
            continue;
        }
        let inner = graph.child(child, 0);
        let inner_node = graph.node(inner);
        let (duplicate, filters, subset_index) = if inner_node.as_any().is::<Duplicate>() {
            (inner, Vec::new(), 0)
        } else {
            if !filtering_supported {
                continue;
            }
            let Some(filter) = inner_node.as_any().downcast_ref::<DuplicateFilter>() else {
                continue;
            };
            (
                graph.child(inner, 0),
                filter.details.filters.clone(),
                filter.details.subset_index,
            )
        };
        if found.ineligible.contains(&duplicate) {
            continue;
        }
        let entry = found.candidates.entry(duplicate).or_insert_with(|| {
            found.order.push(duplicate);
            Vec::new()
        });
        entry.push(AggregateOverDuplicate {
            aggregate: child,
            aggregate_parent: node,
            index_of_aggregate_in_parent: idx,
            filters,
            subset_index,
        });
    }

    path.push(node);
    for idx in 0..graph.child_count(node) {
        let child = graph.child(node, idx);
        walk(
            graph,
            child,
            path,
            found,
            filtering_supported,
            maximum_supported_query_plan_version,
        );
    }
    path.pop();
}

fn replace_with_multi_aggregation(
    graph: &mut PlanGraph,
    duplicate: NodeRef,
    aggregates: &[AggregateOverDuplicate],
) -> Result<(), String> {
    let inner = graph.child(duplicate, 0);
    let group = MultiAggregationGroup::new(graph.subtree(inner)?);
    let group_ref = graph.add(Box::new(group.clone()), vec![inner]);

    for aggregate_over_duplicate in aggregates {
        let aggregate = graph
            .node(aggregate_over_duplicate.aggregate)
            .as_any()
            .downcast_ref::<AggregateExpression>()
            .ok_or("multi-aggregation candidate is not an aggregate expression")?
            .details
            .clone();
        let param = (graph.child_count(aggregate_over_duplicate.aggregate) > 1)
            .then(|| graph.child(aggregate_over_duplicate.aggregate, 1));
        let consumer = MultiAggregationInstance::new(
            MultiAggregationInstanceDetails {
                aggregation: Some(aggregate),
                filters: aggregate_over_duplicate.filters.clone(),
                subset_index: aggregate_over_duplicate.subset_index,
            },
            group.clone(),
            param.map(|param| graph.subtree(param)).transpose()?,
        );
        let mut children = vec![group_ref];
        children.extend(param);
        let consumer_ref = graph.add(Box::new(consumer), children);
        graph.replace_child(
            aggregate_over_duplicate.aggregate_parent,
            aggregate_over_duplicate.index_of_aggregate_in_parent,
            consumer_ref,
        )?;
    }

    Ok(())
}

/// Go `IsSupportedAggregationOperation`.
pub fn is_supported_aggregation_operation(
    op: i32,
    maximum_supported_query_plan_version: QueryPlanVersion,
) -> Result<bool, String> {
    use AggregationOperation as A;
    let is = |candidate: A| candidate as i32 == op;
    if is(A::AGGREGATION_SUM)
        || is(A::AGGREGATION_COUNT)
        || is(A::AGGREGATION_MIN)
        || is(A::AGGREGATION_MAX)
        || is(A::AGGREGATION_AVG)
        || is(A::AGGREGATION_GROUP)
        || is(A::AGGREGATION_STDVAR)
        || is(A::AGGREGATION_STDDEV)
    {
        return Ok(true);
    }
    if is(A::AGGREGATION_QUANTILE) {
        return Ok(maximum_supported_query_plan_version >= QUERY_PLAN_V15);
    }
    if is(A::AGGREGATION_COUNT_VALUES)
        || is(A::AGGREGATION_TOPK)
        || is(A::AGGREGATION_BOTTOMK)
        || is(A::AGGREGATION_LIMITK)
        || is(A::AGGREGATION_LIMIT_RATIO)
    {
        return Ok(false);
    }
    Err(format!(
        "multiaggregation.IsSupportedAggregationOperation: unknown aggregation operation: {}",
        aggregation_operation_describe(op)
    ))
}
