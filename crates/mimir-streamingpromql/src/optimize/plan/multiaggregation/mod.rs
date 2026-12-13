//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/multiaggregation.

use std::collections::BTreeMap;

use crate::optimize::plan::kinds::AggregationOperation;
use crate::optimize::plan::model::{QueryPlan, QueryPlanVersion};
use crate::optimize::plan::node::{
    AggregateExpression, MultiAggregationGroup, MultiAggregationInstance, PlanNode,
};
use crate::optimize::plan::QueryPlanOptimizationPass;

pub mod operator;
pub mod plan_pass;
pub mod planning_nodes;

pub use operator::{
    MultiAggregationInstanceOperator, MultiAggregatorGroupEvaluator,
    MultiAggregatorInstanceOperator,
};

pub fn is_supported_aggregation_operation(
    op: AggregationOperation,
    max_version: QueryPlanVersion,
) -> Result<bool, String> {
    match op {
        AggregationOperation::Sum
        | AggregationOperation::Count
        | AggregationOperation::Min
        | AggregationOperation::Max
        | AggregationOperation::Avg
        | AggregationOperation::Group
        | AggregationOperation::Stdvar
        | AggregationOperation::Stddev => Ok(true),
        AggregationOperation::Quantile => Ok(max_version >= QueryPlanVersion::V15),
        AggregationOperation::CountValues
        | AggregationOperation::Topk
        | AggregationOperation::Bottomk
        | AggregationOperation::Limitk
        | AggregationOperation::LimitRatio => Ok(false),
        AggregationOperation::Unknown => Err(
            "multiaggregation.IsSupportedAggregationOperation: unknown aggregation operation: unknown"
                .into(),
        ),
    }
}

#[derive(Default)]
pub struct OptimizationPass {
    pub aggregation_nodes_replaced: u64,
    pub duplicate_nodes_examined: u64,
    pub duplicate_nodes_replaced: u64,
}

impl OptimizationPass {
    pub fn new() -> Self {
        Self::default()
    }
}

#[derive(Clone, Debug)]
struct DuplicateGroup {
    inner: PlanNode,
    eligible: bool,
    occurrences: usize,
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        "Use multi-aggregation where possible"
    }

    fn apply(
        &mut self,
        mut plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        if maximum_supported_query_plan_version < QueryPlanVersion::V5 {
            return Ok(plan);
        }
        let filtering_supported = maximum_supported_query_plan_version >= QueryPlanVersion::V8;
        let mut groups: BTreeMap<usize, DuplicateGroup> = BTreeMap::new();
        let mut keys: Vec<PlanNode> = Vec::new();
        let mut visit = |node: &PlanNode, path: &[PlanNode]| {
            let PlanNode::Duplicate(duplicate) = node else {
                return Ok(true);
            };
            let key = keys
                .iter()
                .position(|candidate| candidate == duplicate.inner.as_ref())
                .unwrap_or_else(|| {
                    keys.push(duplicate.inner.as_ref().clone());
                    keys.len() - 1
                });
            let eligible = match path.last() {
                Some(PlanNode::AggregateExpression(aggregate)) => {
                    is_supported_aggregation_operation(
                        aggregate.op,
                        maximum_supported_query_plan_version,
                    )
                    .unwrap_or(false)
                }
                Some(PlanNode::DuplicateFilter(_)) if filtering_supported => matches!(
                    path.get(path.len().saturating_sub(2)),
                    Some(PlanNode::AggregateExpression(aggregate))
                        if is_supported_aggregation_operation(
                            aggregate.op,
                            maximum_supported_query_plan_version,
                        )
                        .unwrap_or(false)
                ),
                _ => false,
            };
            groups
                .entry(key)
                .and_modify(|group| {
                    group.eligible &= eligible;
                    group.occurrences += 1;
                })
                .or_insert(DuplicateGroup {
                    inner: duplicate.inner.as_ref().clone(),
                    eligible,
                    occurrences: 1,
                });
            Ok(true)
        };
        crate::optimize::inspect::walk(&plan.root, &mut visit)?;

        self.duplicate_nodes_examined = groups
            .values()
            .filter(|group| group.occurrences > 1)
            .count() as u64;
        for group in groups.into_values() {
            if !group.eligible {
                continue;
            }
            let mut replaced = 0;
            let mut matching_aggregates = 0;
            count_matching_aggregates(
                &plan.root,
                &group.inner,
                filtering_supported,
                maximum_supported_query_plan_version,
                &mut matching_aggregates,
            );
            if matching_aggregates == 0 {
                continue;
            }
            let shared = PlanNode::MultiAggregationGroup(MultiAggregationGroup {
                inner: Box::new(group.inner.clone()),
            });
            replace_aggregates(
                &mut plan.root,
                &group.inner,
                &shared,
                filtering_supported,
                maximum_supported_query_plan_version,
                &mut replaced,
            )?;
            if replaced > 0 {
                self.duplicate_nodes_replaced += 1;
                self.aggregation_nodes_replaced += replaced as u64;
            }
        }
        Ok(plan)
    }
}

fn count_matching_aggregates(
    node: &PlanNode,
    duplicate_inner: &PlanNode,
    filtering_supported: bool,
    max_version: QueryPlanVersion,
    count: &mut usize,
) {
    if let PlanNode::AggregateExpression(aggregate) = node {
        if is_supported_aggregation_operation(aggregate.op, max_version).unwrap_or(false) {
            let matches = match aggregate.inner.as_ref() {
                PlanNode::Duplicate(duplicate) => duplicate.inner.as_ref() == duplicate_inner,
                PlanNode::DuplicateFilter(filter) if filtering_supported => {
                    matches!(filter.inner.as_ref(), PlanNode::Duplicate(duplicate) if duplicate.inner.as_ref() == duplicate_inner)
                }
                _ => false,
            };
            if matches {
                *count += 1;
            }
        }
    }
    for idx in 0..node.child_count() {
        if let Some(child) = node.child(idx) {
            count_matching_aggregates(
                child,
                duplicate_inner,
                filtering_supported,
                max_version,
                count,
            );
        }
    }
}

fn replace_aggregates(
    node: &mut PlanNode,
    duplicate_inner: &PlanNode,
    group: &PlanNode,
    filtering_supported: bool,
    max_version: QueryPlanVersion,
    replaced: &mut usize,
) -> Result<(), String> {
    let mut idx = 0;
    while idx < node.child_count() {
        let Some(child) = node.child(idx).cloned() else {
            idx += 1;
            continue;
        };
        let PlanNode::AggregateExpression(aggregate) = &child else {
            idx += 1;
            continue;
        };
        if !is_supported_aggregation_operation(aggregate.op, max_version).unwrap_or(false) {
            idx += 1;
            continue;
        }
        let (matches, filters, subset_index) = match aggregate.inner.as_ref() {
            PlanNode::Duplicate(duplicate) if duplicate.inner.as_ref() == duplicate_inner => {
                (true, Vec::new(), 0)
            }
            PlanNode::DuplicateFilter(filter) if filtering_supported => match filter.inner.as_ref()
            {
                PlanNode::Duplicate(duplicate) if duplicate.inner.as_ref() == duplicate_inner => {
                    (true, filter.filters.clone(), filter.subset_index)
                }
                _ => (false, Vec::new(), 0),
            },
            _ => (false, Vec::new(), 0),
        };
        if !matches {
            idx += 1;
            continue;
        }
        let instance = MultiAggregationInstance {
            group: Box::new(group.clone()),
            param: aggregate.param.clone(),
            aggregation: AggregateExpression {
                op: aggregate.op,
                grouping: aggregate.grouping.clone(),
                without: aggregate.without,
                param: aggregate.param.clone(),
                inner: aggregate.inner.clone(),
            },
            filters,
            subset_index,
        };
        node.replace_child(idx, PlanNode::MultiAggregationInstance(instance))?;
        *replaced += 1;
        idx += 1;
    }
    for idx in 0..node.child_count() {
        if let Some(child) = node.child_mut(idx) {
            replace_aggregates(
                child,
                duplicate_inner,
                group,
                filtering_supported,
                max_version,
                replaced,
            )?;
        }
    }
    Ok(())
}
