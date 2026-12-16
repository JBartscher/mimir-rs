//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass.go.

use mimir_promql::ValueType;
use mimir_proto::streamingpromqlpb::core::{LabelMatcher as LabelMatcherProto, SubsetMatchers};
use mimir_proto::streamingpromqlpb::functions::Function;

use super::planning_nodes::{Duplicate, DuplicateFilter};
use crate::optimize::plan::rangevectorsplitting::planning::SplitFunctionCall;
use crate::optimize::plan::remoteexec::go_type_name;
use crate::planning::core::{
    function_name, label_matcher_to_prometheus, AggregateExpression, BinaryExpression,
    DeduplicateAndMerge, FunctionCall, MatrixSelector, StepInvariantExpression, StringLiteral,
    Subquery, UnaryExpression, VectorSelector,
};
use crate::planning::graph::{NodeRef, PlanGraph};
use crate::planning::{
    Node, QueryContext, QueryPlan, QueryPlanOptimizationPass, QueryPlanVersion, QUERY_PLAN_V11,
    QUERY_PLAN_V19, QUERY_PLAN_V7,
};
use crate::types::QueryTimeRange;

const METRIC_NAME_LABEL: &str = "__name__";
const BUCKET_LABEL: &str = "le";

/// Go `commonsubexpressionelimination.OptimizationPass`: identifies common subexpressions and
/// injects Duplicate nodes into the query plan where needed.
#[derive(Clone, Copy, Debug)]
pub struct OptimizationPass {
    subset_selector_elimination_enabled: bool,
    range_query_range_vector_elimination_enabled: bool,
}

#[derive(Clone, Copy, Debug)]
struct PathElement {
    node: NodeRef,
    child_index: usize,
    time_range: QueryTimeRange,
}

type Path = Vec<PathElement>;

fn node_at_offset_from_leaf(
    path: &Path,
    offset: usize,
) -> Result<(NodeRef, QueryTimeRange), String> {
    let idx = path.len().checked_sub(offset + 1).ok_or_else(|| {
        format!(
            "path of length {} has no node at offset {offset} from leaf",
            path.len()
        )
    })?;
    let element = path[idx];
    Ok((element.node, element.time_range))
}

fn child_index_at_offset_from_leaf(path: &Path, offset: usize) -> usize {
    path[path.len() - offset - 1].child_index
}

fn path_selector(graph: &PlanGraph, path: &Path) -> Result<(NodeRef, QueryTimeRange), String> {
    let (leaf, time_range) = node_at_offset_from_leaf(path, 0)?;
    if !is_selector(graph.node(leaf)) {
        return Err(format!(
            "node at leaf position is not a selector: {}",
            go_type_name(graph.node(leaf))
        ));
    }
    Ok((leaf, time_range))
}

fn is_selector(node: &dyn Node) -> bool {
    node.as_any().is::<VectorSelector>() || node.as_any().is::<MatrixSelector>()
}

fn selector_matchers(node: &dyn Node) -> &[LabelMatcherProto] {
    if let Some(selector) = node.as_any().downcast_ref::<VectorSelector>() {
        return &selector.details.matchers;
    }
    if let Some(selector) = node.as_any().downcast_ref::<MatrixSelector>() {
        return &selector.details.matchers;
    }
    &[]
}

/// Go `VectorSelector.EquivalentToIgnoringMatchersAndHints` and
/// `MatrixSelector.EquivalentToIgnoringMatchersAndHints`.
fn selector_equivalent_ignoring_matchers_and_hints(a: &dyn Node, b: &dyn Node) -> bool {
    if let Some(a) = a.as_any().downcast_ref::<VectorSelector>() {
        let Some(b) = b.as_any().downcast_ref::<VectorSelector>() else {
            return false;
        };
        return a.details.timestamp == b.details.timestamp
            && a.details.offset == b.details.offset
            && a.details.return_sample_timestamps == b.details.return_sample_timestamps
            && a.details.return_sample_timestamps_preserve_histograms
                == b.details.return_sample_timestamps_preserve_histograms
            && a.details.smoothed == b.details.smoothed;
    }
    if let Some(a) = a.as_any().downcast_ref::<MatrixSelector>() {
        let Some(b) = b.as_any().downcast_ref::<MatrixSelector>() else {
            return false;
        };
        return a.details.timestamp == b.details.timestamp
            && a.details.offset == b.details.offset
            && a.details.range == b.details.range
            && a.details.anchored == b.details.anchored
            && a.details.smoothed == b.details.smoothed
            && a.details.counter_aware == b.details.counter_aware
            && a.details.anchored_resets_changes == b.details.anchored_resets_changes;
    }
    false
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeduplicationStats {
    pub duplicate_selectors_eliminated: i64,
    pub subset_selectors_eliminated: i64,
}

impl DeduplicationStats {
    fn add(&mut self, other: Self) {
        self.duplicate_selectors_eliminated += other.duplicate_selectors_eliminated;
        self.subset_selectors_eliminated += other.subset_selectors_eliminated;
    }
}

#[derive(Clone, Debug, Default)]
struct SharedSelectorGroup {
    paths: Vec<Path>,
    filters: Option<Vec<Vec<LabelMatcherProto>>>,
}

impl SharedSelectorGroup {
    fn add(&mut self, path: Path, additional_matchers: Vec<LabelMatcherProto>) {
        self.paths.push(path);
        if self.filters.is_none() && !additional_matchers.is_empty() {
            self.filters = Some(vec![Vec::new(); self.paths.len() - 1]);
        }
        if let Some(filters) = self.filters.as_mut() {
            filters.push(additional_matchers);
        }
    }

    fn len(&self) -> usize {
        self.paths.len()
    }

    fn has_subset_selectors(&self) -> bool {
        self.filters.is_some()
    }

    fn get_filter_for_path(&self, path_idx: usize) -> &[LabelMatcherProto] {
        match &self.filters {
            Some(filters) => &filters[path_idx],
            None => &[],
        }
    }

    fn compute_stats(&self) -> DeduplicationStats {
        let mut stats = DeduplicationStats::default();
        for idx in 0..self.paths.len() {
            if self.get_filter_for_path(idx).is_empty() {
                stats.duplicate_selectors_eliminated += 1;
            } else {
                stats.subset_selectors_eliminated += 1;
            }
        }
        stats.duplicate_selectors_eliminated -= 1;
        stats
    }

    fn have_any_filters_for_label(&self, name: &str) -> bool {
        self.filters
            .iter()
            .flatten()
            .flatten()
            .any(|filter| filter.name == name)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectorRelationship {
    NotDuplicateOrSubset,
    ExactDuplicateSelectors,
    SubsetSelectors,
}

struct Run<'a> {
    graph: &'a mut PlanGraph,
    duplication_nodes_introduced: u64,
}

impl OptimizationPass {
    pub fn new(
        subset_selector_elimination_enabled: bool,
        range_query_range_vector_elimination_enabled: bool,
    ) -> Self {
        Self {
            subset_selector_elimination_enabled,
            range_query_range_vector_elimination_enabled,
        }
    }

    pub fn apply_to_plan(
        &self,
        mut plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        let Some(root) = plan.root.take() else {
            return Ok(plan);
        };
        let parameters = plan.parameters.clone().unwrap_or_default();
        let (mut graph, root_ref) = PlanGraph::from_tree(root.as_ref());

        let paths = accumulate_path(
            &graph,
            vec![PathElement {
                node: root_ref,
                child_index: 0,
                time_range: parameters.time_range,
            }],
        );
        let selectors_inspected = paths.len();
        let groups = self.group_paths_for_first_iteration(
            &graph,
            paths,
            maximum_supported_query_plan_version >= QUERY_PLAN_V7,
        )?;

        let range_query_range_vector_elimination_enabled = self
            .range_query_range_vector_elimination_enabled
            && maximum_supported_query_plan_version >= QUERY_PLAN_V11;
        let scalar_elimination_enabled = maximum_supported_query_plan_version >= QUERY_PLAN_V19;
        let mut run = Run {
            graph: &mut graph,
            duplication_nodes_introduced: 0,
        };
        let stats = run.apply_deduplication_to_groups(
            &groups,
            0,
            parameters.enable_delayed_name_removal,
            range_query_range_vector_elimination_enabled,
            scalar_elimination_enabled,
        )?;
        // Range vector splitting can materialize and execute a nested Subquery or
        // StepInvariantExpression once per split block.
        run.insert_split_subquery_duplicates(root_ref)?;
        let duplication_nodes_introduced = run.duplication_nodes_introduced;

        crate::planning::metrics::with_optimization_pass_metrics(|m| {
            if let Some(counters) = &m.common_subexpression_elimination {
                counters
                    .duplication_nodes_introduced
                    .inc_by(duplication_nodes_introduced as f64);
                counters
                    .selectors_inspected
                    .inc_by(selectors_inspected as f64);
                counters
                    .duplicate_selectors_eliminated
                    .inc_by(stats.duplicate_selectors_eliminated as f64);
                counters
                    .subset_selectors_eliminated
                    .inc_by(stats.subset_selectors_eliminated as f64);
            }
        });

        plan.root = Some(if duplication_nodes_introduced == 0 {
            root
        } else {
            graph.subtree(root_ref)?
        });
        Ok(plan)
    }

    fn group_paths_for_first_iteration(
        &self,
        graph: &PlanGraph,
        mut paths: Vec<Path>,
        subset_selector_elimination_supported: bool,
    ) -> Result<Vec<SharedSelectorGroup>, String> {
        if !self.subset_selector_elimination_enabled || !subset_selector_elimination_supported {
            return group_paths_for_subsequent_iteration(graph, &paths, 0);
        }

        mimir_common::gosort::sort_by(&mut paths, |a, b| {
            let (Ok((a_selector, _)), Ok((b_selector, _))) =
                (path_selector(graph, a), path_selector(graph, b))
            else {
                return false;
            };
            let a_matchers = selector_matchers(graph.node(a_selector));
            let b_matchers = selector_matchers(graph.node(b_selector));
            let diff = a_matchers.len() as i64 - b_matchers.len() as i64;
            if diff != 0 {
                return diff < 0;
            }
            (count_regex_matches(b_matchers) as i64 - count_regex_matches(a_matchers) as i64) < 0
        });

        let mut already_grouped = vec![false; paths.len()];
        let mut groups = Vec::new();

        for path_idx in 0..paths.len() {
            if already_grouped[path_idx] {
                continue;
            }
            already_grouped[path_idx] = true;
            let (selector, selector_time_range) = path_selector(graph, &paths[path_idx])?;
            let mut group = SharedSelectorGroup::default();

            for other_path_idx in path_idx + 1..paths.len() {
                if already_grouped[other_path_idx] {
                    continue;
                }
                let (other_selector, other_time_range) =
                    path_selector(graph, &paths[other_path_idx])?;
                if selector_time_range != other_time_range
                    || !selector_equivalent_ignoring_matchers_and_hints(
                        graph.node(selector),
                        graph.node(other_selector),
                    )
                {
                    continue;
                }
                let (relationship, additional_matchers) = selectors_are_duplicate_or_subset(
                    selector_matchers(graph.node(selector)),
                    selector_matchers(graph.node(other_selector)),
                );
                if relationship == SelectorRelationship::NotDuplicateOrSubset {
                    continue;
                }
                if group.len() == 0 {
                    group.add(paths[path_idx].clone(), Vec::new());
                }
                group.add(paths[other_path_idx].clone(), additional_matchers);
                already_grouped[other_path_idx] = true;
            }

            if group.len() > 0 {
                groups.push(group);
            }
        }

        Ok(groups)
    }
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        "Eliminate common subexpressions"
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

fn accumulate_path(graph: &PlanGraph, mut so_far: Path) -> Vec<Path> {
    let Some(last) = so_far.last().copied() else {
        return Vec::new();
    };
    let node = graph.node(last.node);
    if is_selector(node) {
        return vec![so_far];
    }
    let child_count = graph.child_count(last.node);
    if child_count == 0 {
        return Vec::new();
    }
    let child_time_range = node.children_time_range(last.time_range);
    if child_count == 1 {
        so_far.push(PathElement {
            node: graph.child(last.node, 0),
            child_index: 0,
            time_range: child_time_range,
        });
        return accumulate_path(graph, so_far);
    }

    let mut paths = Vec::with_capacity(child_count);
    for child_idx in 0..child_count {
        if should_skip_child(node, child_idx) {
            continue;
        }
        let mut path = so_far.clone();
        path.push(PathElement {
            node: graph.child(last.node, child_idx),
            child_index: child_idx,
            time_range: child_time_range,
        });
        paths.extend(accumulate_path(graph, path));
    }
    paths
}

/// Go `OptimizationPass.ShouldSkipChild`: the second argument to info() is never deduplicated.
pub fn should_skip_child(node: &dyn Node, child_idx: usize) -> bool {
    node.as_any()
        .downcast_ref::<FunctionCall>()
        .is_some_and(|call| {
            call.details.function == Function::FUNCTION_INFO as i32 && child_idx == 1
        })
}

pub fn count_regex_matches(matchers: &[LabelMatcherProto]) -> usize {
    matchers
        .iter()
        .filter(|m| m.r#type == 2 || m.r#type == 3)
        .count()
}

fn group_paths_for_subsequent_iteration(
    graph: &PlanGraph,
    paths: &[Path],
    offset: usize,
) -> Result<Vec<SharedSelectorGroup>, String> {
    let mut already_grouped = vec![false; paths.len()];
    let mut groups = Vec::new();

    for path_idx in 0..paths.len() {
        if already_grouped[path_idx] {
            continue;
        }
        already_grouped[path_idx] = true;
        let (leaf, leaf_time_range) = node_at_offset_from_leaf(&paths[path_idx], offset)?;
        let mut group = SharedSelectorGroup::default();

        for other_path_idx in path_idx + 1..paths.len() {
            if already_grouped[other_path_idx] {
                continue;
            }
            let (other_leaf, other_time_range) =
                node_at_offset_from_leaf(&paths[other_path_idx], offset)?;
            if leaf == other_leaf {
                continue;
            }
            if !equivalent_nodes(graph, leaf, other_leaf, None)
                || leaf_time_range != other_time_range
            {
                continue;
            }
            if group.len() == 0 {
                group.add(paths[path_idx].clone(), Vec::new());
            }
            group.add(paths[other_path_idx].clone(), Vec::new());
            already_grouped[other_path_idx] = true;
        }

        if group.len() > 0 {
            groups.push(group);
        }
    }

    Ok(groups)
}

impl Run<'_> {
    /// Go `insertSplitSubqueryDuplicates`: inserts Duplicate nodes around every Subquery and
    /// StepInvariantExpression inside a subquery wrapped by a SplitFunctionCall.
    fn insert_split_subquery_duplicates(&mut self, n: NodeRef) -> Result<usize, String> {
        let mut introduced = 0;
        if self.graph.node(n).as_any().is::<SplitFunctionCall>() {
            let inner = self.graph.child(n, 0);
            if self.graph.child_count(inner) != 1 {
                return Err(format!(
                    "expected SplitFunctionCall's inner function call to have exactly one child, got {}",
                    self.graph.child_count(inner)
                ));
            }
            let child = unwrap_duplicate(self.graph, self.graph.child(inner, 0));
            if self.graph.node(child).as_any().is::<Subquery>() {
                introduced += self.insert_duplicates_across_split_blocks(child)?;
            }
        }
        for idx in 0..self.graph.child_count(n) {
            let child = self.graph.child(n, idx);
            introduced += self.insert_split_subquery_duplicates(child)?;
        }
        Ok(introduced)
    }

    /// Go `insertDuplicatesAcrossSplitBlocks`: wraps the child of every Subquery and
    /// StepInvariantExpression in `n`'s subtree, at any depth, so different split blocks can
    /// materialize it more than once.
    fn insert_duplicates_across_split_blocks(&mut self, n: NodeRef) -> Result<usize, String> {
        let node = self.graph.node(n);
        if node.as_any().is::<Subquery>() || node.as_any().is::<StepInvariantExpression>() {
            if self.graph.child_count(n) != 1 {
                return Err(format!(
                    "expected node of type {} to have exactly one child, got {}",
                    proto_node_type_name(node),
                    self.graph.child_count(n)
                ));
            }
            let child = self.graph.child(n, 0);
            if self.graph.node(child).as_any().is::<Duplicate>() {
                // A further nested Subquery or StepInvariantExpression may still need its own.
                return self.insert_duplicates_across_split_blocks(child);
            }
            let result_type = self.graph.node(child).result_type()?;
            if result_type != ValueType::Vector && result_type != ValueType::Scalar {
                return Err(format!(
                    "cannot insert a Duplicate node for {} node ({}) across split blocks: unexpected result type {}",
                    proto_node_type_name(self.graph.node(n)),
                    self.graph.node(n).describe(),
                    result_type
                ));
            }
            let introduced = self.insert_duplicates_across_split_blocks(child)?;
            let duplicate = Duplicate::new(self.graph.subtree(child)?);
            let duplicate_ref = self.graph.add(Box::new(duplicate), vec![child]);
            self.duplication_nodes_introduced += 1;
            self.graph.replace_child(n, 0, duplicate_ref)?;
            return Ok(introduced + 1);
        }
        let mut introduced = 0;
        for idx in 0..self.graph.child_count(n) {
            let child = self.graph.child(n, idx);
            introduced += self.insert_duplicates_across_split_blocks(child)?;
        }
        Ok(introduced)
    }

    fn apply_deduplication_to_groups(
        &mut self,
        groups: &[SharedSelectorGroup],
        offset: usize,
        delayed_name_removal_enabled: bool,
        range_query_range_vector_elimination_enabled: bool,
        scalar_elimination_enabled: bool,
    ) -> Result<DeduplicationStats, String> {
        let mut total = DeduplicationStats::default();
        for group in groups {
            total.add(self.apply_deduplication(
                group,
                offset,
                delayed_name_removal_enabled,
                range_query_range_vector_elimination_enabled,
                scalar_elimination_enabled,
            )?);
        }
        Ok(total)
    }

    fn apply_deduplication(
        &mut self,
        group: &SharedSelectorGroup,
        offset: usize,
        delayed_name_removal_enabled: bool,
        range_query_range_vector_elimination_enabled: bool,
        scalar_elimination_enabled: bool,
    ) -> Result<DeduplicationStats, String> {
        let duplicate_path_length = find_common_subexpression_length(
            self.graph,
            group,
            offset + 1,
            delayed_name_removal_enabled,
        )?;

        let first_path = &group.paths[0];
        let (duplicated_expression, time_range) =
            node_at_offset_from_leaf(first_path, duplicate_path_length - 1)?;
        let result_type = self.graph.node(duplicated_expression).result_type()?;

        let mut skip_longer_expressions = false;
        let mut skipped_because_result_type_unsupported = false;
        let mut stats = group.compute_stats();

        match result_type {
            ValueType::Vector => {
                skip_longer_expressions =
                    self.introduce_duplicate_node(group, duplicate_path_length)?;
            }
            ValueType::Scalar => {
                if scalar_elimination_enabled {
                    skip_longer_expressions =
                        self.introduce_duplicate_node(group, duplicate_path_length)?;
                } else {
                    skipped_because_result_type_unsupported = true;
                    stats = DeduplicationStats::default();
                }
            }
            ValueType::Matrix => {
                if range_query_range_vector_elimination_enabled || time_range.is_instant {
                    skip_longer_expressions =
                        self.introduce_duplicate_node(group, duplicate_path_length)?;
                } else if self
                    .graph
                    .node(duplicated_expression)
                    .as_any()
                    .is::<Subquery>()
                {
                    skip_longer_expressions =
                        self.introduce_duplicate_node(group, duplicate_path_length - 1)?;
                } else {
                    skipped_because_result_type_unsupported = true;
                    stats = DeduplicationStats::default();
                }
            }
            other => {
                return Err(format!(
                    "unexpected result type in common subexpression elimination: {}",
                    value_type_name(other)
                ))
            }
        }

        if skip_longer_expressions {
            return Ok(stats);
        }
        if group.len() <= 2 {
            return Ok(stats);
        }

        let subsequent_groups =
            group_paths_for_subsequent_iteration(self.graph, &group.paths, duplicate_path_length)?;
        let next_level_stats = self.apply_deduplication_to_groups(
            &subsequent_groups,
            duplicate_path_length,
            delayed_name_removal_enabled,
            range_query_range_vector_elimination_enabled,
            scalar_elimination_enabled,
        )?;
        if skipped_because_result_type_unsupported {
            stats = next_level_stats;
        }
        Ok(stats)
    }

    /// Go `introduceDuplicateNode`: returns true if a Duplicate node already exists at the
    /// expected location.
    fn introduce_duplicate_node(
        &mut self,
        group: &SharedSelectorGroup,
        duplicate_path_length: usize,
    ) -> Result<bool, String> {
        let basis_path = &group.paths[0];
        let (parent_of_duplicate, _) = node_at_offset_from_leaf(basis_path, duplicate_path_length)?;
        let expected_duplicated_expression = self.graph.child(
            parent_of_duplicate,
            child_index_at_offset_from_leaf(basis_path, duplicate_path_length - 1),
        );
        if self
            .graph
            .node(expected_duplicated_expression)
            .as_any()
            .is::<Duplicate>()
        {
            return Ok(true);
        }

        let duplicated_expression_offset = duplicate_path_length - 1;
        let (duplicated_expression, _) =
            node_at_offset_from_leaf(basis_path, duplicated_expression_offset)?;
        let duplicate = Duplicate::new(self.graph.subtree(duplicated_expression)?);
        let duplicate_ref = self
            .graph
            .add(Box::new(duplicate.clone()), vec![duplicated_expression]);
        self.duplication_nodes_introduced += 1;
        let (leaf, _) = node_at_offset_from_leaf(basis_path, 0)?;

        for (path_idx, path) in group.paths.iter().enumerate() {
            let (parent_of_duplicate, _) = node_at_offset_from_leaf(path, duplicate_path_length)?;
            let mut new_child = duplicate_ref;

            let filters = group.get_filter_for_path(path_idx);
            if !filters.is_empty() {
                let (selector, _) = path_selector(self.graph, path)?;
                let all_matchers = selector_matchers(self.graph.node(selector)).to_vec();
                let subset_index =
                    self.find_or_add_subset_to_selector(leaf, all_matchers, filters)?;
                new_child = self.graph.add(
                    Box::new(DuplicateFilter::new(
                        filters.to_vec(),
                        subset_index as i64,
                        duplicate.clone(),
                    )),
                    vec![duplicate_ref],
                );
            }

            self.graph.replace_child(
                parent_of_duplicate,
                child_index_at_offset_from_leaf(path, duplicated_expression_offset),
                new_child,
            )?;

            let (eliminated_expression, _) =
                node_at_offset_from_leaf(path, duplicated_expression_offset)?;
            merge_hints(self.graph, duplicated_expression, eliminated_expression)?;
        }

        Ok(false)
    }

    fn find_or_add_subset_to_selector(
        &mut self,
        target_selector: NodeRef,
        all_matchers: Vec<LabelMatcherProto>,
        subset: &[LabelMatcherProto],
    ) -> Result<usize, String> {
        let node = self.graph.node(target_selector);
        if let Some(selector) = node.as_any().downcast_ref::<VectorSelector>() {
            let mut selector = selector.clone();
            let idx =
                find_or_add_subset_to_list(&mut selector.details.subsets, all_matchers, subset);
            self.graph.set_node(target_selector, Box::new(selector));
            return Ok(idx);
        }
        if let Some(selector) = node.as_any().downcast_ref::<MatrixSelector>() {
            let mut selector = selector.clone();
            let idx =
                find_or_add_subset_to_list(&mut selector.details.subsets, all_matchers, subset);
            self.graph.set_node(target_selector, Box::new(selector));
            return Ok(idx);
        }
        Err(format!(
            "expected a selector type to add subsets to, but got {}",
            go_type_name(node)
        ))
    }
}

fn find_or_add_subset_to_list(
    subsets: &mut Vec<SubsetMatchers>,
    all_matchers: Vec<LabelMatcherProto>,
    subset: &[LabelMatcherProto],
) -> usize {
    if let Some(idx) = subsets
        .iter()
        .position(|e| e.filter.as_slice() == subset && e.all_matchers == all_matchers)
    {
        return idx;
    }
    subsets.push(SubsetMatchers {
        filter: subset.to_vec(),
        all_matchers,
    });
    subsets.len() - 1
}

/// Go `findCommonSubexpressionLength`.
fn find_common_subexpression_length(
    graph: &PlanGraph,
    group: &SharedSelectorGroup,
    offset: usize,
    delayed_name_removal_enabled: bool,
) -> Result<usize, String> {
    let mut length = offset;
    let first_path = &group.paths[0];

    while length + 1 < first_path.len() {
        let (first_node, first_node_time_range) = node_at_offset_from_leaf(first_path, length)?;
        let (first_selector, _) = node_at_offset_from_leaf(first_path, 0)?;

        if group.has_subset_selectors()
            && !is_safe_to_apply_filtering_after(
                graph,
                first_node,
                group,
                delayed_name_removal_enabled,
            )?
        {
            return Ok(length);
        }

        for path in &group.paths[1..] {
            if length >= path.len() {
                return Ok(length);
            }
            let (other_node, other_node_time_range) = node_at_offset_from_leaf(path, length)?;
            if first_node == other_node {
                return Ok(length);
            }
            let (other_selector, _) = node_at_offset_from_leaf(path, 0)?;
            if !equivalent_nodes(
                graph,
                first_node,
                other_node,
                Some((first_selector, other_selector)),
            ) || first_node_time_range != other_node_time_range
            {
                return Ok(length);
            }
        }

        length += 1;
    }

    Ok(length)
}

/// Go `planning.NodeType.String()`.
fn proto_node_type_name(node: &dyn Node) -> String {
    mimir_proto::streamingpromqlpb::planning::NodeType::try_from(node.node_type().as_i32())
        .map(|t| format!("{t:?}"))
        .unwrap_or_else(|_| node.node_type().as_i32().to_string())
}

/// Go `unwrapDuplicate`.
fn unwrap_duplicate(graph: &PlanGraph, mut n: NodeRef) -> NodeRef {
    loop {
        let node = graph.node(n).as_any();
        if node.is::<Duplicate>() || node.is::<DuplicateFilter>() {
            n = graph.child(n, 0);
        } else {
            return n;
        }
    }
}

fn is_safe_to_apply_filtering_after(
    graph: &PlanGraph,
    node_ref: NodeRef,
    group: &SharedSelectorGroup,
    delayed_name_removal_enabled: bool,
) -> Result<bool, String> {
    let node = graph.node(node_ref);
    let any = node.as_any();
    if any.is::<Subquery>() {
        return Ok(true);
    }
    if any.is::<FunctionCall>() {
        return is_safe_to_apply_filtering_after_function(
            graph,
            node_ref,
            group,
            delayed_name_removal_enabled,
        );
    }
    if any.is::<SplitFunctionCall>() {
        // A SplitFunctionCall produces the series of its inner FunctionCall.
        return is_safe_to_apply_filtering_after_function(
            graph,
            graph.child(node_ref, 0),
            group,
            delayed_name_removal_enabled,
        );
    }
    if any.is::<UnaryExpression>() {
        return Ok(
            delayed_name_removal_enabled || !group.have_any_filters_for_label(METRIC_NAME_LABEL)
        );
    }
    if let Some(aggregate) = any.downcast_ref::<AggregateExpression>() {
        if aggregate.details.without {
            for label in &aggregate.details.grouping {
                if group.have_any_filters_for_label(label) {
                    return Ok(false);
                }
            }
            return Ok(!group.have_any_filters_for_label(METRIC_NAME_LABEL));
        }
        for filter in group.filters.iter().flatten().flatten() {
            if !aggregate.details.grouping.contains(&filter.name) {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    Ok(any.is::<DeduplicateAndMerge>())
}

fn is_safe_to_apply_filtering_after_function(
    graph: &PlanGraph,
    call_ref: NodeRef,
    group: &SharedSelectorGroup,
    delayed_name_removal_enabled: bool,
) -> Result<bool, String> {
    use Function as F;
    let Some(call) = graph.node(call_ref).as_any().downcast_ref::<FunctionCall>() else {
        return Ok(false);
    };
    let function = call.details.function;
    let is = |candidates: &[F]| candidates.iter().any(|f| *f as i32 == function);

    if is(&[
        F::FUNCTION_ABS,
        F::FUNCTION_ACOS,
        F::FUNCTION_ACOSH,
        F::FUNCTION_ASIN,
        F::FUNCTION_ASINH,
        F::FUNCTION_ATAN,
        F::FUNCTION_ATANH,
        F::FUNCTION_AVG_OVER_TIME,
        F::FUNCTION_CEIL,
        F::FUNCTION_CHANGES,
        F::FUNCTION_CLAMP,
        F::FUNCTION_CLAMP_MAX,
        F::FUNCTION_CLAMP_MIN,
        F::FUNCTION_COS,
        F::FUNCTION_COSH,
        F::FUNCTION_COUNT_OVER_TIME,
        F::FUNCTION_DAYS_IN_MONTH,
        F::FUNCTION_DAY_OF_MONTH,
        F::FUNCTION_DAY_OF_WEEK,
        F::FUNCTION_DAY_OF_YEAR,
        F::FUNCTION_DEG,
        F::FUNCTION_DELTA,
        F::FUNCTION_DERIV,
        F::FUNCTION_DOUBLE_EXPONENTIAL_SMOOTHING,
        F::FUNCTION_EXP,
        F::FUNCTION_FLOOR,
        F::FUNCTION_HISTOGRAM_AVG,
        F::FUNCTION_HISTOGRAM_COUNT,
        F::FUNCTION_HISTOGRAM_STDDEV,
        F::FUNCTION_HISTOGRAM_STDVAR,
        F::FUNCTION_HISTOGRAM_SUM,
        F::FUNCTION_HOUR,
        F::FUNCTION_IDELTA,
        F::FUNCTION_INCREASE,
        F::FUNCTION_IRATE,
        F::FUNCTION_LN,
        F::FUNCTION_LOG10,
        F::FUNCTION_LOG2,
        F::FUNCTION_MAD_OVER_TIME,
        F::FUNCTION_MAX_OVER_TIME,
        F::FUNCTION_MINUTE,
        F::FUNCTION_MIN_OVER_TIME,
        F::FUNCTION_MONTH,
        F::FUNCTION_PREDICT_LINEAR,
        F::FUNCTION_PRESENT_OVER_TIME,
        F::FUNCTION_QUANTILE_OVER_TIME,
        F::FUNCTION_RAD,
        F::FUNCTION_RATE,
        F::FUNCTION_RESETS,
        F::FUNCTION_ROUND,
        F::FUNCTION_SGN,
        F::FUNCTION_SIN,
        F::FUNCTION_SINH,
        F::FUNCTION_SQRT,
        F::FUNCTION_STDDEV_OVER_TIME,
        F::FUNCTION_STDVAR_OVER_TIME,
        F::FUNCTION_SUM_OVER_TIME,
        F::FUNCTION_TAN,
        F::FUNCTION_TANH,
        F::FUNCTION_TIMESTAMP,
        F::FUNCTION_TS_OF_FIRST_OVER_TIME,
        F::FUNCTION_TS_OF_LAST_OVER_TIME,
        F::FUNCTION_TS_OF_MAX_OVER_TIME,
        F::FUNCTION_TS_OF_MIN_OVER_TIME,
        F::FUNCTION_YEAR,
    ]) {
        return Ok(
            delayed_name_removal_enabled || !group.have_any_filters_for_label(METRIC_NAME_LABEL)
        );
    }

    if is(&[
        F::FUNCTION_ADAPTIVE_METRICS_RESERVED_1,
        F::FUNCTION_ADAPTIVE_METRICS_RESERVED_2,
        F::FUNCTION_LAST_OVER_TIME,
        F::FUNCTION_SHARDING_AVG,
        F::FUNCTION_SHARDING_CONCAT,
        F::FUNCTION_SORT,
        F::FUNCTION_SORT_BY_LABEL,
        F::FUNCTION_SORT_BY_LABEL_DESC,
        F::FUNCTION_SORT_DESC,
        F::FUNCTION_FIRST_OVER_TIME,
    ]) {
        return Ok(true);
    }

    if is(&[
        F::FUNCTION_SCALAR,
        F::FUNCTION_ABSENT,
        F::FUNCTION_ABSENT_OVER_TIME,
        F::FUNCTION_INFO,
    ]) {
        return Ok(false);
    }

    if is(&[F::FUNCTION_LABEL_JOIN, F::FUNCTION_LABEL_REPLACE]) {
        let destination_label = extract_destination_label(graph, call_ref)?;
        return Ok(!group.have_any_filters_for_label(&destination_label));
    }

    if is(&[
        F::FUNCTION_HISTOGRAM_FRACTION,
        F::FUNCTION_HISTOGRAM_QUANTILE,
    ]) {
        if group.have_any_filters_for_label(BUCKET_LABEL) {
            return Ok(false);
        }
        if delayed_name_removal_enabled {
            return Ok(true);
        }
        return Ok(!group.have_any_filters_for_label(METRIC_NAME_LABEL));
    }

    if is(&[F::FUNCTION_HISTOGRAM_QUANTILES]) {
        if group.have_any_filters_for_label(BUCKET_LABEL) {
            return Ok(false);
        }
        let quantile_label = extract_destination_label(graph, call_ref)?;
        if group.have_any_filters_for_label(&quantile_label) {
            return Ok(false);
        }
        if delayed_name_removal_enabled {
            return Ok(true);
        }
        return Ok(!group.have_any_filters_for_label(METRIC_NAME_LABEL));
    }

    if is(&[
        F::FUNCTION_MAX_OF,
        F::FUNCTION_MIN_OF,
        F::FUNCTION_PI,
        F::FUNCTION_VECTOR,
        F::FUNCTION_TIME,
    ]) {
        return Ok(false);
    }

    Err(format!(
        "IsSafeToApplyFilteringAfterFunction: unknown function {}",
        function_name(function)
    ))
}

fn extract_destination_label(graph: &PlanGraph, call_ref: NodeRef) -> Result<String, String> {
    let name = graph
        .node(call_ref)
        .as_any()
        .downcast_ref::<FunctionCall>()
        .map(|call| function_name(call.details.function))
        .unwrap_or_default();
    let arg_count = graph.child_count(call_ref);
    if arg_count < 2 {
        return Err(format!(
            "expected {name} call to have at least 2 arguments, got {arg_count}"
        ));
    }
    let arg = graph.node(graph.child(call_ref, 1));
    let Some(literal) = arg.as_any().downcast_ref::<StringLiteral>() else {
        return Err(format!(
            "expected second argument of {name} call to be a string literal, got {}",
            go_type_name(arg)
        ));
    };
    Ok(literal.details.value.clone())
}

fn merge_hints(
    graph: &mut PlanGraph,
    retained: NodeRef,
    eliminated: NodeRef,
) -> Result<(), String> {
    if graph.node(retained).as_any().is::<Duplicate>() {
        return Ok(());
    }
    let eliminated_node = graph.node(eliminated).clone_box();
    graph
        .node_mut(retained)
        .merge_hints(eliminated_node.as_ref())?;

    let retained_child_count = graph.child_count(retained);
    let eliminated_child_count = graph.child_count(eliminated);
    if retained_child_count != eliminated_child_count {
        return Err(format!(
            "retained and eliminated nodes have different number of children: {retained_child_count} vs {eliminated_child_count}"
        ));
    }
    for idx in 0..retained_child_count {
        let (retained_child, eliminated_child) =
            (graph.child(retained, idx), graph.child(eliminated, idx));
        merge_hints(graph, retained_child, eliminated_child)?;
    }
    Ok(())
}

/// Go `equivalentNodes`: true if a and b are equivalent, including their children. The
/// selectors, if given, are assumed to be equivalent.
fn equivalent_nodes(
    graph: &PlanGraph,
    a: NodeRef,
    b: NodeRef,
    selectors: Option<(NodeRef, NodeRef)>,
) -> bool {
    if let Some((a_selector, b_selector)) = selectors {
        if a == a_selector && b == b_selector {
            return true;
        }
    }
    if !binary_expression_fill_values_have_same_bits(graph.node(a), graph.node(b)) {
        return false;
    }
    if !graph
        .node(a)
        .equivalent_to_ignoring_hints_and_children(graph.node(b))
    {
        return false;
    }
    let a_child_count = graph.child_count(a);
    if a_child_count != graph.child_count(b) {
        return false;
    }
    (0..a_child_count)
        .all(|idx| equivalent_nodes(graph, graph.child(a, idx), graph.child(b, idx), selectors))
}

fn binary_expression_fill_values_have_same_bits(a: &dyn Node, b: &dyn Node) -> bool {
    let (Some(a), Some(b)) = (
        a.as_any().downcast_ref::<BinaryExpression>(),
        b.as_any().downcast_ref::<BinaryExpression>(),
    ) else {
        return true;
    };
    let (Some(a), Some(b)) = (&a.details.vector_matching, &b.details.vector_matching) else {
        return true;
    };
    let (a, b) = (&a.fill_values, &b.fill_values);
    if a.lhs_set && b.lhs_set && a.lhs.to_bits() != b.lhs.to_bits() {
        return false;
    }
    !a.rhs_set || !b.rhs_set || a.rhs.to_bits() == b.rhs.to_bits()
}

/// Go `SelectorsAreDuplicateOrSubset`: ExactDuplicateSelectors if first and second are the
/// same, SubsetSelectors (with the additional matchers) if second is a subset of first.
pub fn selectors_are_duplicate_or_subset(
    first: &[LabelMatcherProto],
    second: &[LabelMatcherProto],
) -> (SelectorRelationship, Vec<LabelMatcherProto>) {
    if first.len() > second.len() {
        return (SelectorRelationship::NotDuplicateOrSubset, Vec::new());
    }
    if first.len() == second.len() && first == second {
        return (SelectorRelationship::ExactDuplicateSelectors, Vec::new());
    }

    let mut next_second_idx = 0;
    let mut subset_matchers = Vec::new();

    for first_matcher in first {
        let mut found_match = false;
        while next_second_idx < second.len() {
            let second_matcher = &second[next_second_idx];
            let comparison = compare_matchers(first_matcher, second_matcher);
            if comparison == std::cmp::Ordering::Equal {
                next_second_idx += 1;
                found_match = true;
                break;
            } else if comparison == std::cmp::Ordering::Less {
                return (SelectorRelationship::NotDuplicateOrSubset, Vec::new());
            }

            if second_matcher.name == first_matcher.name
                && second_matcher_is_subset_of_first_matcher(first_matcher, second_matcher)
            {
                subset_matchers.push(second_matcher.clone());
                next_second_idx += 1;
                found_match = true;
                break;
            }

            subset_matchers.push(second_matcher.clone());
            next_second_idx += 1;
        }

        if !found_match {
            return (SelectorRelationship::NotDuplicateOrSubset, Vec::new());
        }
    }

    subset_matchers.extend_from_slice(&second[next_second_idx..]);
    (SelectorRelationship::SubsetSelectors, subset_matchers)
}

/// Go `core.CompareMatchers`.
fn compare_matchers(first: &LabelMatcherProto, second: &LabelMatcherProto) -> std::cmp::Ordering {
    first
        .name
        .cmp(&second.name)
        .then_with(|| first.r#type.cmp(&second.r#type))
        .then_with(|| first.value.cmp(&second.value))
}

/// Go `secondMatcherIsSubsetOfFirstMatcher`: all label values matching second also match first.
pub fn second_matcher_is_subset_of_first_matcher(
    first: &LabelMatcherProto,
    second: &LabelMatcherProto,
) -> bool {
    if second.r#type != 0 {
        return false;
    }
    if first.r#type != 2 && first.r#type != 3 {
        return false;
    }
    let regexp = LabelMatcherProto {
        r#type: 2,
        name: first.name.clone(),
        value: first.value.clone(),
    };
    let Ok(matcher) = label_matcher_to_prometheus(&regexp) else {
        return false;
    };
    let matches = matcher.matches(&second.value);
    if first.r#type == 3 {
        !matches
    } else {
        matches
    }
}

fn value_type_name(value_type: ValueType) -> &'static str {
    match value_type {
        ValueType::None => "none",
        ValueType::Vector => "vector",
        ValueType::Scalar => "scalar",
        ValueType::Matrix => "matrix",
        ValueType::String => "string",
    }
}
