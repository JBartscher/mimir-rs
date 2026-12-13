//! Ported from optimization_pass.go.

use std::cmp::Ordering;

use crate::optimize::inspect;
use crate::optimize::plan::kinds::{Function, ValueType};
use crate::optimize::plan::model::{LabelMatcher, MatcherType, QueryPlan, QueryPlanVersion};
use crate::optimize::plan::node::{compare_matchers, label_matcher_slices_equal, PlanNode};
use crate::optimize::plan::QueryPlanOptimizationPass;
use crate::types::data::QueryTimeRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectorRelationship {
    NotDuplicateOrSubset,
    ExactDuplicateSelectors,
    SubsetSelectors,
}

pub fn count_regex_matches(matchers: &[LabelMatcher]) -> usize {
    matchers
        .iter()
        .filter(|matcher| {
            matches!(
                matcher.match_type,
                MatcherType::Regexp | MatcherType::NotRegexp
            )
        })
        .count()
}

pub fn second_matcher_is_subset_of_first(first: &LabelMatcher, second: &LabelMatcher) -> bool {
    if second.match_type != MatcherType::Equal {
        return false;
    }
    if !matches!(
        first.match_type,
        MatcherType::Regexp | MatcherType::NotRegexp
    ) {
        return false;
    }
    let Ok(regex) = regex::Regex::new(&format!("^(?:{})$", first.value)) else {
        return false;
    };
    let matched = regex.is_match(&second.value);
    if first.match_type == MatcherType::NotRegexp {
        !matched
    } else {
        matched
    }
}

pub fn selectors_are_duplicate_or_subset(
    first: &[LabelMatcher],
    second: &[LabelMatcher],
) -> (SelectorRelationship, Vec<LabelMatcher>) {
    if first.len() > second.len() {
        return (SelectorRelationship::NotDuplicateOrSubset, Vec::new());
    }
    if first.len() == second.len() && first.iter().zip(second).all(|(a, b)| a.equal(b)) {
        return (SelectorRelationship::ExactDuplicateSelectors, Vec::new());
    }

    let mut next_second_idx = 0;
    let mut subset_matchers: Vec<LabelMatcher> = Vec::new();
    for first_matcher in first {
        let mut found_match = false;
        while next_second_idx < second.len() {
            let second_matcher = &second[next_second_idx];
            let comparison = compare_matchers(first_matcher, second_matcher);
            if comparison == Ordering::Equal {
                next_second_idx += 1;
                found_match = true;
                break;
            }
            if comparison == Ordering::Less {
                return (SelectorRelationship::NotDuplicateOrSubset, Vec::new());
            }
            if second_matcher.name == first_matcher.name
                && second_matcher_is_subset_of_first(first_matcher, second_matcher)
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

#[derive(Clone, Debug)]
pub struct PathElement {
    pub node: PlanNode,
    pub child_index: usize,
    pub time_range: QueryTimeRange,
    pub source_id: usize,
    pub root_path: Vec<usize>,
}

#[derive(Clone, Debug, Default)]
pub struct SharedSelectorGroup {
    pub paths: Vec<Vec<PathElement>>,
    pub filters: Option<Vec<Vec<LabelMatcher>>>,
}

impl SharedSelectorGroup {
    pub fn len(&self) -> usize {
        self.paths.len()
    }

    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    pub fn has_subset_selectors(&self) -> bool {
        self.filters.is_some()
    }

    pub fn add(&mut self, path: Vec<PathElement>, additional_matchers: Vec<LabelMatcher>) {
        if self.paths.is_empty() {
            self.paths = Vec::with_capacity(2);
        }
        self.paths.push(path);
        if self.filters.is_none() && !additional_matchers.is_empty() {
            let mut filters = Vec::with_capacity(self.paths.len());
            filters.resize(self.paths.len() - 1, Vec::new());
            self.filters = Some(filters);
        }
        if let Some(filters) = self.filters.as_mut() {
            filters.push(additional_matchers);
        }
    }

    pub fn get_filter_for_path(&self, path_idx: usize) -> Option<&[LabelMatcher]> {
        self.filters
            .as_ref()
            .and_then(|filters| filters.get(path_idx))
            .map(|filters| filters.as_slice())
    }

    pub fn compute_stats(&self) -> (usize, usize) {
        let mut duplicate: usize = 0;
        let mut subset = 0;
        for idx in 0..self.paths.len() {
            if self
                .get_filter_for_path(idx)
                .is_some_and(|filters| !filters.is_empty())
            {
                subset += 1;
            } else {
                duplicate += 1;
            }
        }
        duplicate = duplicate.saturating_sub(1);
        (duplicate, subset)
    }

    pub fn have_any_filters_for_label(&self, name: &str) -> bool {
        self.filters
            .as_ref()
            .is_some_and(|filters| filters.iter().flatten().any(|filter| filter.name == name))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeduplicationStats {
    pub duplicate_selectors_eliminated: usize,
    pub subset_selectors_eliminated: usize,
}

impl DeduplicationStats {
    fn add(&mut self, other: Self) {
        self.duplicate_selectors_eliminated += other.duplicate_selectors_eliminated;
        self.subset_selectors_eliminated += other.subset_selectors_eliminated;
    }
}

pub struct OptimizationPass {
    pub subset_selector_elimination_enabled: bool,
    pub range_query_range_vector_elimination_enabled: bool,
    pub duplication_nodes_introduced: usize,
    pub duplicate_selectors_eliminated: usize,
    pub subset_selectors_eliminated: usize,
    pub selectors_inspected: usize,
}

impl OptimizationPass {
    pub fn new(
        subset_selector_elimination_enabled: bool,
        range_query_range_vector_elimination_enabled: bool,
    ) -> Self {
        Self {
            subset_selector_elimination_enabled,
            range_query_range_vector_elimination_enabled,
            duplication_nodes_introduced: 0,
            duplicate_selectors_eliminated: 0,
            subset_selectors_eliminated: 0,
            selectors_inspected: 0,
        }
    }

    pub fn name(&self) -> &str {
        "Eliminate common subexpressions"
    }

    pub fn accumulate_paths(
        &self,
        root: &PlanNode,
        time_range: QueryTimeRange,
    ) -> Vec<Vec<PathElement>> {
        let root_path = Vec::new();
        let path = vec![PathElement {
            source_id: root as *const PlanNode as usize,
            node: root.clone(),
            child_index: 0,
            time_range,
            root_path,
        }];
        self.accumulate_path(path)
    }

    fn accumulate_path(&self, mut path: Vec<PathElement>) -> Vec<Vec<PathElement>> {
        let Some(last) = path.last().cloned() else {
            return Vec::new();
        };
        if matches!(
            last.node,
            PlanNode::VectorSelector(_) | PlanNode::MatrixSelector(_)
        ) {
            return vec![path];
        }
        let child_count = last.node.child_count();
        if child_count == 0 {
            return Vec::new();
        }
        let child_time_range = children_time_range_for_cse(&last.node, &last.time_range);
        if child_count == 1 {
            let Some(child) = last.node.child(0).cloned() else {
                return Vec::new();
            };
            let mut root_path = last.root_path;
            root_path.push(0);
            path.push(PathElement {
                source_id: child_source_id(&last.node, 0),
                node: child,
                child_index: 0,
                time_range: child_time_range,
                root_path,
            });
            return self.accumulate_path(path);
        }

        let mut paths = Vec::new();
        for child_index in 0..child_count {
            if should_skip_child(&last.node, child_index) {
                continue;
            }
            let Some(child) = last.node.child(child_index).cloned() else {
                continue;
            };
            let mut root_path = last.root_path.clone();
            root_path.push(child_index);
            let mut child_path = path.clone();
            child_path.push(PathElement {
                source_id: child_source_id(&last.node, child_index),
                node: child,
                child_index,
                time_range: child_time_range,
                root_path,
            });
            paths.extend(self.accumulate_path(child_path));
        }
        paths
    }
}
fn children_time_range_for_cse(node: &PlanNode, parent: &QueryTimeRange) -> QueryTimeRange {
    match node {
        PlanNode::Subquery(subquery) => {
            crate::planning::core::subquery_children_time_range_with_offset_ms(
                *parent,
                std::time::Duration::from_millis(subquery.range_ms.max(0) as u64),
                std::time::Duration::from_millis(subquery.step_ms.max(1) as u64),
                subquery.offset_ms,
                subquery.timestamp_ms,
            )
        }
        PlanNode::StepInvariantExpression(_) => QueryTimeRange::new_instant(0),
        _ => *parent,
    }
}

fn child_source_id(parent: &PlanNode, child_index: usize) -> usize {
    parent
        .child(child_index)
        .map(|child| child as *const PlanNode as usize)
        .unwrap_or(0)
}

fn node_at_offset(path: &[PathElement], offset: usize) -> Option<&PathElement> {
    path.len()
        .checked_sub(offset + 1)
        .and_then(|index| path.get(index))
}

fn node_at_path<'a>(root: &'a PlanNode, path: &[usize]) -> Option<&'a PlanNode> {
    let mut node = unwrap_duplicate_node(root);
    for index in path {
        node = node.child(*index)?;
        node = unwrap_duplicate_node(node);
    }
    Some(node)
}

fn node_at_path_mut<'a>(root: &'a mut PlanNode, path: &[usize]) -> Option<&'a mut PlanNode> {
    let mut node = unwrap_duplicate_node_mut(root);
    for index in path {
        node = node.child_mut(*index)?;
        node = unwrap_duplicate_node_mut(node);
    }
    Some(node)
}

fn unwrap_duplicate_node(mut node: &PlanNode) -> &PlanNode {
    loop {
        match node {
            PlanNode::Duplicate(duplicate) => node = duplicate.inner.as_ref(),
            PlanNode::DuplicateFilter(filter) => node = filter.inner.as_ref(),
            _ => return node,
        }
    }
}

fn unwrap_duplicate_node_mut(mut node: &mut PlanNode) -> &mut PlanNode {
    loop {
        match node {
            PlanNode::Duplicate(duplicate) => node = duplicate.inner.as_mut(),
            PlanNode::DuplicateFilter(filter) => node = filter.inner.as_mut(),
            _ => return node,
        }
    }
}

fn resolve_node_at_offset<'a>(
    root: Option<&'a PlanNode>,
    path: &'a [PathElement],
    offset: usize,
) -> Option<&'a PlanNode> {
    let element = node_at_offset(path, offset)?;
    match root {
        Some(root) => {
            let resolved = resolve_path_to_unwrapped_node(root, &element.root_path)?;
            node_at_path(root, &resolved)
        }
        None => Some(unwrap_duplicate_node(&element.node)),
    }
}

fn resolve_path_to_unwrapped_node(root: &PlanNode, path: &[usize]) -> Option<Vec<usize>> {
    let mut node = root;
    for index in path {
        node = unwrap_duplicate_node(node).child(*index)?;
    }
    Some(path.to_vec())
}

fn resolve_path_for_child(root: &PlanNode, element: &PathElement) -> Vec<usize> {
    resolve_path_to_unwrapped_node(root, &element.root_path)
        .unwrap_or_else(|| element.root_path.clone())
}

fn selector_leaf(path: &[PathElement]) -> Option<&PlanNode> {
    path.last().map(|element| &element.node).filter(|node| {
        matches!(
            node,
            PlanNode::VectorSelector(_) | PlanNode::MatrixSelector(_)
        )
    })
}

fn selector_matchers(node: &PlanNode) -> &[LabelMatcher] {
    match node {
        PlanNode::VectorSelector(selector) => &selector.matchers,
        PlanNode::MatrixSelector(selector) => &selector.matchers,
        _ => &[],
    }
}

fn selector_subsets_mut(
    node: &mut PlanNode,
) -> Option<&mut Vec<crate::optimize::plan::model::SubsetMatchers>> {
    match node {
        PlanNode::VectorSelector(selector) => Some(&mut selector.subsets),
        PlanNode::MatrixSelector(selector) => Some(&mut selector.subsets),
        _ => None,
    }
}

fn selector_equivalent_ignoring_matchers_and_hints(a: &PlanNode, b: &PlanNode) -> bool {
    match (a, b) {
        (PlanNode::VectorSelector(a), PlanNode::VectorSelector(b)) => {
            a.timestamp_ms == b.timestamp_ms
                && a.offset_ms == b.offset_ms
                && a.return_sample_timestamps == b.return_sample_timestamps
                && a.return_sample_timestamps_preserve_histograms
                    == b.return_sample_timestamps_preserve_histograms
                && a.smoothed == b.smoothed
        }
        (PlanNode::MatrixSelector(a), PlanNode::MatrixSelector(b)) => {
            a.timestamp_ms == b.timestamp_ms
                && a.offset_ms == b.offset_ms
                && a.range_ms == b.range_ms
                && a.anchored == b.anchored
                && a.smoothed == b.smoothed
                && a.counter_aware == b.counter_aware
                && a.anchored_resets_changes == b.anchored_resets_changes
        }
        _ => false,
    }
}

fn selector_exact_equivalent(a: &PlanNode, b: &PlanNode) -> bool {
    match (a, b) {
        (PlanNode::VectorSelector(a), PlanNode::VectorSelector(b)) => {
            selector_equivalent_ignoring_matchers_and_hints(
                &PlanNode::VectorSelector(a.clone()),
                &PlanNode::VectorSelector(b.clone()),
            ) && a.matchers == b.matchers
                && a.subsets == b.subsets
        }
        (PlanNode::MatrixSelector(a), PlanNode::MatrixSelector(b)) => {
            selector_equivalent_ignoring_matchers_and_hints(
                &PlanNode::MatrixSelector(a.clone()),
                &PlanNode::MatrixSelector(b.clone()),
            ) && a.matchers == b.matchers
                && a.subsets == b.subsets
        }
        _ => false,
    }
}

pub fn binary_expression_fill_values_have_same_bits(a: &PlanNode, b: &PlanNode) -> bool {
    let (PlanNode::BinaryExpression(a), PlanNode::BinaryExpression(b)) = (a, b) else {
        return true;
    };
    let (Some(a_match), Some(b_match)) = (a.vector_matching.as_ref(), b.vector_matching.as_ref())
    else {
        return true;
    };
    if a_match.fill_values.lhs_set
        && b_match.fill_values.lhs_set
        && a_match.fill_values.lhs != b_match.fill_values.lhs
    {
        return false;
    }
    !a_match.fill_values.rhs_set
        || !b_match.fill_values.rhs_set
        || a_match.fill_values.rhs == b_match.fill_values.rhs
}

pub fn label_matcher_slices_are_equal(a: &[LabelMatcher], b: &[LabelMatcher]) -> bool {
    label_matcher_slices_equal(a, b)
}

pub fn should_skip_child(node: &PlanNode, child_idx: usize) -> bool {
    matches!(node, PlanNode::FunctionCall(function) if function.function == Function::INFO && child_idx == 1)
}

pub fn duplicate_node_count(node: &PlanNode) -> usize {
    let mut count = 0;
    let mut visit = |n: &PlanNode, _: &[PlanNode]| {
        if matches!(n, PlanNode::Duplicate(_)) {
            count += 1;
        }
        Ok(true)
    };
    let _ = inspect::walk(node, &mut visit);
    count
}

pub fn is_safe_to_apply_filtering_after_function(
    function: Function,
    group: &SharedSelectorGroup,
    delayed_name_removal_enabled: bool,
) -> Result<bool, String> {
    is_safe_to_apply_filtering_after_function_call(
        function,
        &[],
        group,
        delayed_name_removal_enabled,
    )
}

pub fn is_safe_to_apply_filtering_after_function_call(
    function: Function,
    args: &[PlanNode],
    group: &SharedSelectorGroup,
    delayed_name_removal_enabled: bool,
) -> Result<bool, String> {
    let name_label = crate::optimize::plan::model::METRIC_NAME_LABEL;
    let bucket_label = crate::optimize::plan::model::BUCKET_LABEL;
    let safe_for_name =
        || delayed_name_removal_enabled || !group.have_any_filters_for_label(name_label);
    match function {
        Function::ABS
        | Function::ACOS
        | Function::ACOSH
        | Function::ASIN
        | Function::ASINH
        | Function::ATAN
        | Function::ATANH
        | Function::AVG_OVER_TIME
        | Function::CEIL
        | Function::CHANGES
        | Function::CLAMP
        | Function::CLAMP_MAX
        | Function::CLAMP_MIN
        | Function::COS
        | Function::COSH
        | Function::COUNT_OVER_TIME
        | Function::DAYS_IN_MONTH
        | Function::DAY_OF_MONTH
        | Function::DAY_OF_WEEK
        | Function::DAY_OF_YEAR
        | Function::DEG
        | Function::DELTA
        | Function::DERIV
        | Function::DOUBLE_EXPONENTIAL_SMOOTHING
        | Function::EXP
        | Function::FLOOR
        | Function::HISTOGRAM_AVG
        | Function::HISTOGRAM_COUNT
        | Function::HISTOGRAM_STDDEV
        | Function::HISTOGRAM_STDVAR
        | Function::HISTOGRAM_SUM
        | Function::HOUR
        | Function::IDELTA
        | Function::INCREASE
        | Function::IRATE
        | Function::LN
        | Function::LOG10
        | Function::LOG2
        | Function::MAD_OVER_TIME
        | Function::MAX_OVER_TIME
        | Function::MINUTE
        | Function::MIN_OVER_TIME
        | Function::MONTH
        | Function::PREDICT_LINEAR
        | Function::PRESENT_OVER_TIME
        | Function::QUANTILE_OVER_TIME
        | Function::RAD
        | Function::RATE
        | Function::RESETS
        | Function::ROUND
        | Function::SGN
        | Function::SIN
        | Function::SINH
        | Function::SQRT
        | Function::STDDEV_OVER_TIME
        | Function::STDVAR_OVER_TIME
        | Function::SUM_OVER_TIME
        | Function::TAN
        | Function::TANH
        | Function::TIMESTAMP
        | Function::TS_OF_FIRST_OVER_TIME
        | Function::TS_OF_LAST_OVER_TIME
        | Function::TS_OF_MAX_OVER_TIME
        | Function::TS_OF_MIN_OVER_TIME
        | Function::YEAR => Ok(safe_for_name()),
        Function::ADAPTIVE_METRICS_RESERVED_1
        | Function::ADAPTIVE_METRICS_RESERVED_2
        | Function::LAST_OVER_TIME
        | Function::SHARDING_AVG
        | Function::SHARDING_CONCAT
        | Function::SORT
        | Function::SORT_BY_LABEL
        | Function::SORT_BY_LABEL_DESC
        | Function::SORT_DESC
        | Function::FIRST_OVER_TIME => Ok(true),
        Function::SCALAR | Function::ABSENT | Function::ABSENT_OVER_TIME | Function::INFO => {
            Ok(false)
        }
        Function::LABEL_JOIN | Function::LABEL_REPLACE => {
            let destination = extract_destination_label(function, args)?;
            Ok(!group.have_any_filters_for_label(&destination))
        }
        Function::HISTOGRAM_FRACTION | Function::HISTOGRAM_QUANTILE => {
            if group.have_any_filters_for_label(bucket_label) {
                return Ok(false);
            }
            Ok(safe_for_name())
        }
        Function::HISTOGRAM_QUANTILES => {
            if group.have_any_filters_for_label(bucket_label) {
                return Ok(false);
            }
            let destination = extract_destination_label(function, args)?;
            if group.have_any_filters_for_label(&destination) {
                return Ok(false);
            }
            Ok(safe_for_name())
        }
        Function::MAX_OF | Function::MIN_OF | Function::PI | Function::VECTOR | Function::TIME => {
            Ok(false)
        }
        _ => Err(format!(
            "IsSafeToApplyFilteringAfterFunction: unknown function {}",
            function.promql_name()
        )),
    }
}

fn extract_destination_label(function: Function, args: &[PlanNode]) -> Result<String, String> {
    if args.len() < 2 {
        return Err(format!(
            "expected {} call to have at least 2 arguments, got {}",
            function.promql_name(),
            args.len()
        ));
    }
    match &args[1] {
        PlanNode::StringLiteral(literal) => Ok(literal.value.clone()),
        other => Err(format!(
            "expected second argument of {} call to be a string literal, got {}",
            function.promql_name(),
            other.node_type()
        )),
    }
}

pub fn is_safe_to_apply_filtering_after(
    node: &PlanNode,
    group: &SharedSelectorGroup,
    delayed_name_removal_enabled: bool,
) -> Result<bool, String> {
    match node {
        PlanNode::Subquery(_) | PlanNode::DeduplicateAndMerge(_) => Ok(true),
        PlanNode::FunctionCall(function) => is_safe_to_apply_filtering_after_function_call(
            function.function,
            &function.args,
            group,
            delayed_name_removal_enabled,
        ),
        PlanNode::SplitFunctionCall(split) => match split.inner.as_ref() {
            PlanNode::FunctionCall(function) => is_safe_to_apply_filtering_after_function_call(
                function.function,
                &function.args,
                group,
                delayed_name_removal_enabled,
            ),
            _ => Ok(false),
        },
        PlanNode::UnaryExpression(_) => Ok(delayed_name_removal_enabled
            || !group.have_any_filters_for_label(crate::optimize::plan::model::METRIC_NAME_LABEL)),
        PlanNode::AggregateExpression(aggregate) => {
            if aggregate.without {
                if aggregate
                    .grouping
                    .iter()
                    .any(|label| group.have_any_filters_for_label(label))
                {
                    return Ok(false);
                }
                return Ok(!group
                    .have_any_filters_for_label(crate::optimize::plan::model::METRIC_NAME_LABEL));
            }
            if let Some(filters) = group.filters.as_ref() {
                for filter in filters.iter().flatten() {
                    if !aggregate.grouping.contains(&filter.name) {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}
impl OptimizationPass {
    pub fn group_paths_for_first_iteration(
        &self,
        paths: &mut [Vec<PathElement>],
        subset_selector_elimination_supported: bool,
    ) -> Vec<SharedSelectorGroup> {
        if !self.subset_selector_elimination_enabled || !subset_selector_elimination_supported {
            return self.group_paths_for_subsequent_iteration(paths, 0);
        }

        paths.sort_by(|a, b| {
            let Some(a_selector) = selector_leaf(a) else {
                return Ordering::Equal;
            };
            let Some(b_selector) = selector_leaf(b) else {
                return Ordering::Equal;
            };
            let a_matchers = selector_matchers(a_selector);
            let b_matchers = selector_matchers(b_selector);
            let matcher_diff = a_matchers.len() as isize - b_matchers.len() as isize;
            if matcher_diff != 0 {
                return matcher_diff.cmp(&0);
            }
            count_regex_matches(b_matchers).cmp(&count_regex_matches(a_matchers))
        });

        let mut already_grouped = vec![false; paths.len()];
        let mut groups = Vec::new();
        for path_idx in 0..paths.len() {
            if already_grouped[path_idx] {
                continue;
            }
            already_grouped[path_idx] = true;
            let Some(path) = paths.get(path_idx).cloned() else {
                continue;
            };
            let Some(selector) = selector_leaf(&path) else {
                continue;
            };
            let selector_time_range = path
                .last()
                .map(|element| element.time_range)
                .unwrap_or_default();
            let mut group = SharedSelectorGroup::default();

            for (other_offset, grouped) in already_grouped
                .iter_mut()
                .enumerate()
                .take(paths.len())
                .skip(path_idx + 1)
            {
                if *grouped {
                    continue;
                }
                let Some(other_path) = paths.get(other_offset) else {
                    continue;
                };
                let Some(other_selector) = selector_leaf(other_path) else {
                    continue;
                };
                let other_time_range = other_path
                    .last()
                    .map(|element| element.time_range)
                    .unwrap_or_default();
                if selector_time_range != other_time_range
                    || !selector_equivalent_ignoring_matchers_and_hints(selector, other_selector)
                {
                    continue;
                }
                let relationship = selectors_are_duplicate_or_subset(
                    selector_matchers(selector),
                    selector_matchers(other_selector),
                );
                if relationship.0 == SelectorRelationship::NotDuplicateOrSubset {
                    continue;
                }
                if group.is_empty() {
                    group.add(path.clone(), Vec::new());
                }
                group.add(other_path.clone(), relationship.1);
                *grouped = true;
            }

            if !group.is_empty() {
                groups.push(group);
            }
        }
        groups
    }

    pub fn group_paths_for_subsequent_iteration(
        &self,
        paths: &[Vec<PathElement>],
        offset: usize,
    ) -> Vec<SharedSelectorGroup> {
        let mut already_grouped = vec![false; paths.len()];
        let mut groups = Vec::new();
        for path_idx in 0..paths.len() {
            if already_grouped[path_idx] {
                continue;
            }
            already_grouped[path_idx] = true;
            let Some(path) = paths.get(path_idx) else {
                continue;
            };
            let Some(leaf) = node_at_offset(path, offset) else {
                continue;
            };
            let mut group = SharedSelectorGroup::default();
            for (other_offset, grouped) in already_grouped
                .iter_mut()
                .enumerate()
                .take(paths.len())
                .skip(path_idx + 1)
            {
                if *grouped {
                    continue;
                }
                let Some(other_path) = paths.get(other_offset) else {
                    continue;
                };
                let Some(other_leaf) = node_at_offset(other_path, offset) else {
                    continue;
                };
                if leaf.root_path == other_leaf.root_path {
                    continue;
                }
                let leaf_time_range = leaf.time_range;
                let other_leaf_time_range = other_leaf.time_range;
                let current_leaf = unwrap_duplicate_node(&leaf.node);
                let other_current_leaf = unwrap_duplicate_node(&other_leaf.node);
                if !equivalent_nodes_for_group(current_leaf, other_current_leaf, false)
                    || leaf_time_range != other_leaf_time_range
                {
                    continue;
                }
                if group.is_empty() {
                    group.add(path.clone(), Vec::new());
                }
                group.add(other_path.clone(), Vec::new());
                *grouped = true;
            }
            if !group.is_empty() {
                groups.push(group);
            }
        }
        groups
    }

    fn find_common_subexpression_length(
        &self,
        root: &PlanNode,
        group: &SharedSelectorGroup,
        offset: usize,
        delayed_name_removal_enabled: bool,
    ) -> Result<usize, String> {
        let mut length = offset;
        let Some(first_path) = group.paths.first() else {
            return Ok(length);
        };
        while length + 1 < first_path.len() {
            let Some(first_element) = node_at_offset(first_path, length) else {
                return Ok(length);
            };
            let Some(first_node) = resolve_node_at_offset(Some(root), first_path, length) else {
                return Ok(length);
            };
            if group.has_subset_selectors()
                && !is_safe_to_apply_filtering_after(
                    first_node,
                    group,
                    delayed_name_removal_enabled,
                )?
            {
                return Ok(length);
            }
            for path in group.paths.iter().skip(1) {
                if length >= path.len() {
                    return Ok(length);
                }
                let Some(other_element) = node_at_offset(path, length) else {
                    return Ok(length);
                };
                if first_element.root_path == other_element.root_path {
                    return Ok(length);
                }
                let Some(other_node) = resolve_node_at_offset(Some(root), path, length) else {
                    return Ok(length);
                };
                if !equivalent_nodes_for_group(first_node, other_node, true)
                    || first_element.time_range != other_element.time_range
                {
                    return Ok(length);
                }
            }
            length += 1;
        }
        Ok(length)
    }

    fn apply_deduplication_to_groups(
        &mut self,
        root: &mut PlanNode,
        groups: &[SharedSelectorGroup],
        offset: usize,
        delayed_name_removal_enabled: bool,
        range_query_range_vector_elimination_enabled: bool,
        scalar_elimination_enabled: bool,
    ) -> Result<DeduplicationStats, String> {
        let mut total = DeduplicationStats::default();
        for group in groups {
            total.add(self.apply_deduplication(
                root,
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
        root: &mut PlanNode,
        group: &SharedSelectorGroup,
        offset: usize,
        delayed_name_removal_enabled: bool,
        range_query_range_vector_elimination_enabled: bool,
        scalar_elimination_enabled: bool,
    ) -> Result<DeduplicationStats, String> {
        let duplicate_path_length = self.find_common_subexpression_length(
            root,
            group,
            offset + 1,
            delayed_name_removal_enabled,
        )?;
        let Some(first_path) = group.paths.first() else {
            return Ok(DeduplicationStats::default());
        };
        let Some(duplicated_element) =
            node_at_offset(first_path, duplicate_path_length.saturating_sub(1)).cloned()
        else {
            return Ok(DeduplicationStats::default());
        };
        let duplicated_path = resolve_path_for_child(root, &duplicated_element);
        let Some(duplicated_expression) = node_at_path(root, &duplicated_path).cloned() else {
            return Ok(DeduplicationStats::default());
        };
        let time_range = duplicated_element.time_range;
        let result_type = duplicated_expression.result_type()?;

        let mut skip_longer_expressions = false;
        let mut skipped_because_result_type_unsupported = false;
        let mut stats = group.compute_stats();
        match result_type {
            ValueType::Vector => {
                skip_longer_expressions =
                    self.introduce_duplicate_node(root, group, duplicate_path_length)?;
            }
            ValueType::Scalar => {
                if scalar_elimination_enabled {
                    skip_longer_expressions =
                        self.introduce_duplicate_node(root, group, duplicate_path_length)?;
                } else {
                    skipped_because_result_type_unsupported = true;
                    stats = (0, 0);
                }
            }
            ValueType::Matrix => {
                if range_query_range_vector_elimination_enabled || time_range.is_instant {
                    skip_longer_expressions =
                        self.introduce_duplicate_node(root, group, duplicate_path_length)?;
                } else if matches!(duplicated_expression, PlanNode::Subquery(_)) {
                    skip_longer_expressions = self.introduce_duplicate_node(
                        root,
                        group,
                        duplicate_path_length.saturating_sub(1),
                    )?;
                } else {
                    skipped_because_result_type_unsupported = true;
                    stats = (0, 0);
                }
            }
            _ => {
                return Err(format!(
                    "unexpected result type in common subexpression elimination: {result_type:?}"
                ));
            }
        }

        let mut result_stats = DeduplicationStats {
            duplicate_selectors_eliminated: stats.0,
            subset_selectors_eliminated: stats.1,
        };
        if skip_longer_expressions || group.len() <= 2 {
            return Ok(result_stats);
        }
        let subsequent_groups =
            self.group_paths_for_subsequent_iteration(&group.paths, duplicate_path_length);
        let next_stats = self.apply_deduplication_to_groups(
            root,
            &subsequent_groups,
            duplicate_path_length,
            delayed_name_removal_enabled,
            range_query_range_vector_elimination_enabled,
            scalar_elimination_enabled,
        )?;
        if skipped_because_result_type_unsupported {
            result_stats = next_stats;
        }
        Ok(result_stats)
    }

    fn introduce_duplicate_node(
        &mut self,
        root: &mut PlanNode,
        group: &SharedSelectorGroup,
        duplicate_path_length: usize,
    ) -> Result<bool, String> {
        if duplicate_path_length == 0 {
            return Ok(false);
        }
        let Some(basis_path) = group.paths.first() else {
            return Ok(false);
        };
        let Some(parent_element) = node_at_offset(basis_path, duplicate_path_length).cloned()
        else {
            return Ok(false);
        };
        let Some(child_element) = node_at_offset(basis_path, duplicate_path_length - 1).cloned()
        else {
            return Ok(false);
        };
        let parent_path = resolve_path_for_child(root, &parent_element);
        let child_path = resolve_path_for_child(root, &child_element);
        let mut parent = &*root;
        for index in &parent_path {
            parent = parent
                .child(*index)
                .ok_or_else(|| "could not resolve parent of duplicated expression".to_string())?;
        }
        if matches!(
            parent.child(child_element.child_index),
            Some(PlanNode::Duplicate(_))
        ) {
            return Ok(true);
        }
        let Some(mut duplicated_expression) = node_at_path(root, &child_path).cloned() else {
            return Err("could not resolve duplicated expression".into());
        };
        let mut eliminated_expressions = Vec::new();
        for path in &group.paths {
            let Some(path_child_element) = node_at_offset(path, duplicate_path_length - 1) else {
                continue;
            };
            let eliminated_path = resolve_path_for_child(root, path_child_element);
            if let Some(eliminated_expression) = node_at_path(root, &eliminated_path) {
                eliminated_expressions.push(eliminated_expression.clone());
            }
        }
        for eliminated_expression in &eliminated_expressions {
            merge_hints_from_eliminated(&mut duplicated_expression, eliminated_expression)?;
        }
        self.duplication_nodes_introduced += 1;

        for (path_idx, path) in group.paths.iter().enumerate() {
            let Some(parent_element) = node_at_offset(path, duplicate_path_length).cloned() else {
                continue;
            };
            let Some(child_element) = node_at_offset(path, duplicate_path_length - 1).cloned()
            else {
                continue;
            };
            let eliminated_path = resolve_path_for_child(root, &child_element);
            let Some(_eliminated_expression) = node_at_path(root, &eliminated_path).cloned() else {
                continue;
            };
            let mut new_child = PlanNode::Duplicate(crate::optimize::plan::node::Duplicate {
                inner: Box::new(duplicated_expression.clone()),
            });
            let filters = group.get_filter_for_path(path_idx).unwrap_or(&[]);
            if !filters.is_empty() {
                let all_matchers = selector_leaf(path)
                    .map(|selector| selector_matchers(selector).to_vec())
                    .unwrap_or_default();
                let target_path = basis_path
                    .last()
                    .map(|leaf| leaf.root_path.clone())
                    .unwrap_or_default();
                let subset_index = self.find_or_add_subset_to_selector(
                    root,
                    &target_path,
                    &all_matchers,
                    filters,
                )?;
                new_child =
                    PlanNode::DuplicateFilter(crate::optimize::plan::node::DuplicateFilter {
                        inner: Box::new(new_child),
                        filters: filters.to_vec(),
                        subset_index: subset_index as i64,
                    });
            }

            let parent_path = resolve_path_for_child(root, &parent_element);
            let Some(parent) = node_at_path_mut(root, &parent_path) else {
                return Err("could not resolve parent of duplicated expression".into());
            };
            parent.replace_child(child_element.child_index, new_child)?;
        }
        Ok(false)
    }

    fn find_or_add_subset_to_selector(
        &self,
        root: &mut PlanNode,
        target_root_path: &[usize],
        all_matchers: &[LabelMatcher],
        subset: &[LabelMatcher],
    ) -> Result<usize, String> {
        let Some(target) = node_at_path_mut(root, target_root_path) else {
            return Err("could not resolve selector to add subset to".into());
        };
        let target = unwrap_duplicate_node_mut(target);
        let Some(subsets) = selector_subsets_mut(target) else {
            return Err("expected a selector type to add subsets to".into());
        };
        if let Some(index) = subsets.iter().position(|existing| {
            label_matcher_slices_equal(&existing.filter, subset)
                && label_matcher_slices_equal(&existing.all_matchers, all_matchers)
        }) {
            return Ok(index);
        }
        let index = subsets.len();
        subsets.push(crate::optimize::plan::model::SubsetMatchers {
            filter: subset.to_vec(),
            all_matchers: all_matchers.to_vec(),
        });
        Ok(index)
    }
}

fn equivalent_nodes_for_group(a: &PlanNode, b: &PlanNode, assume_leaf: bool) -> bool {
    if matches!(a, PlanNode::VectorSelector(_) | PlanNode::MatrixSelector(_))
        || matches!(b, PlanNode::VectorSelector(_) | PlanNode::MatrixSelector(_))
    {
        if assume_leaf {
            return true;
        }
        return selector_exact_equivalent(a, b);
    }
    if !binary_expression_fill_values_have_same_bits(a, b) {
        return false;
    }
    if !a.equivalent_to_ignoring_hints_and_children(b) {
        return false;
    }
    if a.child_count() != b.child_count() {
        return false;
    }
    for idx in 0..a.child_count() {
        let (Some(a_child), Some(b_child)) = (a.child(idx), b.child(idx)) else {
            return false;
        };
        if !equivalent_nodes_for_group(a_child, b_child, assume_leaf) {
            return false;
        }
    }
    true
}
fn merge_hints_from_eliminated(
    retained: &mut PlanNode,
    eliminated: &PlanNode,
) -> Result<(), String> {
    if matches!(retained, PlanNode::Duplicate(_)) {
        return Ok(());
    }
    match (&mut *retained, eliminated) {
        (PlanNode::VectorSelector(retained), PlanNode::VectorSelector(eliminated)) => {
            retained.skip_histogram_buckets &= eliminated.skip_histogram_buckets;
        }
        (PlanNode::MatrixSelector(retained), PlanNode::MatrixSelector(eliminated)) => {
            retained.skip_histogram_buckets &= eliminated.skip_histogram_buckets;
        }
        (PlanNode::BinaryExpression(retained), PlanNode::BinaryExpression(eliminated)) => {
            merge_binary_hints(retained, eliminated)?;
        }
        _ => {}
    }
    if retained.child_count() != eliminated.child_count() {
        return Err(format!(
            "retained and eliminated nodes have different number of children: {} vs {}",
            retained.child_count(),
            eliminated.child_count()
        ));
    }
    for idx in 0..retained.child_count() {
        if let (Some(retained_child), Some(eliminated_child)) =
            (retained.child_mut(idx), eliminated.child(idx))
        {
            merge_hints_from_eliminated(retained_child, eliminated_child)?;
        }
    }
    Ok(())
}

fn merge_binary_hints(
    retained: &mut crate::optimize::plan::node::BinaryExpression,
    eliminated: &crate::optimize::plan::node::BinaryExpression,
) -> Result<(), String> {
    if retained.vector_matching != eliminated.vector_matching {
        return Err("cannot merge hints from BinaryExpression into BinaryExpression".into());
    }
    let retained_exclude = retained
        .hints
        .as_ref()
        .is_some_and(|hints| hints.include.is_empty());
    let eliminated_exclude = eliminated
        .hints
        .as_ref()
        .is_some_and(|hints| hints.include.is_empty());
    if retained_exclude != eliminated_exclude {
        return Err("cannot merge hints for binary expressions with different hints".into());
    }
    let retained_list = if retained_exclude {
        retained.hints.as_ref().map(|hints| &hints.exclude)
    } else {
        retained.hints.as_ref().map(|hints| &hints.include)
    };
    let eliminated_list = if eliminated_exclude {
        eliminated.hints.as_ref().map(|hints| &hints.exclude)
    } else {
        eliminated.hints.as_ref().map(|hints| &hints.include)
    };
    if retained_list == eliminated_list {
        Ok(())
    } else {
        Err("cannot merge hints for binary expressions with different hints".into())
    }
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        OptimizationPass::name(self)
    }

    fn apply(
        &mut self,
        mut plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        let time_range = plan.parameters.time_range;
        let mut paths = self.accumulate_paths(&plan.root, time_range);
        self.selectors_inspected += paths.len();
        let groups = self.group_paths_for_first_iteration(
            &mut paths,
            maximum_supported_query_plan_version >= QueryPlanVersion::V7,
        );
        let range_query_range_vector_elimination_enabled = self
            .range_query_range_vector_elimination_enabled
            && maximum_supported_query_plan_version >= QueryPlanVersion::V11;
        let scalar_elimination_enabled =
            maximum_supported_query_plan_version >= QueryPlanVersion::V19;
        let stats = self.apply_deduplication_to_groups(
            &mut plan.root,
            &groups,
            0,
            plan.parameters.enable_delayed_name_removal,
            range_query_range_vector_elimination_enabled,
            scalar_elimination_enabled,
        )?;
        self.duplicate_selectors_eliminated += stats.duplicate_selectors_eliminated;
        self.subset_selectors_eliminated += stats.subset_selectors_eliminated;
        self.duplication_nodes_introduced +=
            self.insert_split_subquery_duplicates(&mut plan.root)?;
        plan.version = plan.root.minimum_required_plan_version(&time_range);
        Ok(plan)
    }
}

pub fn unwrap_duplicate(node: &PlanNode) -> &PlanNode {
    unwrap_duplicate_node(node)
}

pub fn is_subquery_or_step_invariant_expression(node: &PlanNode) -> bool {
    matches!(
        node,
        PlanNode::Subquery(_) | PlanNode::StepInvariantExpression(_)
    )
}

impl OptimizationPass {
    pub fn insert_split_subquery_duplicates(
        &mut self,
        node: &mut PlanNode,
    ) -> Result<usize, String> {
        let mut introduced = 0;
        if let PlanNode::SplitFunctionCall(split) = node {
            if split.inner.child_count() != 1 {
                return Err(format!(
                    "expected SplitFunctionCall's inner function call to have exactly one child, got {}",
                    split.inner.child_count()
                ));
            }
            if let Some(child) = split.inner.child(0).cloned() {
                if matches!(unwrap_duplicate_node(&child), PlanNode::Subquery(_)) {
                    let mut subquery = child;
                    let count = self.insert_duplicates_across_split_blocks(&mut subquery)?;
                    if let Some(slot) = split.inner.child_mut(0) {
                        *slot = subquery;
                    }
                    introduced += count;
                }
            }
        }
        for idx in 0..node.child_count() {
            if let Some(child) = node.child_mut(idx) {
                introduced += self.insert_split_subquery_duplicates(child)?;
            }
        }
        Ok(introduced)
    }

    pub fn insert_duplicates_across_split_blocks(
        &mut self,
        node: &mut PlanNode,
    ) -> Result<usize, String> {
        if is_subquery_or_step_invariant_expression(node) {
            if node.child_count() != 1 {
                return Err(format!(
                    "expected node of type {} to have exactly one child, got {}",
                    node.node_type(),
                    node.child_count()
                ));
            }
            let child = node
                .child(0)
                .cloned()
                .ok_or_else(|| "missing child".to_string())?;
            if matches!(child, PlanNode::Duplicate(_) | PlanNode::DuplicateFilter(_)) {
                return Ok(0);
            }
            let result_type = child.result_type()?;
            if result_type != ValueType::Vector && result_type != ValueType::Scalar {
                return Err(format!(
                    "cannot insert a Duplicate node for {} node ({}) across split blocks: unexpected result type {:?}",
                    node.node_type(),
                    node.describe(),
                    result_type
                ));
            }
            let mut child = child;
            let introduced = self.insert_duplicates_across_split_blocks(&mut child)?;
            if let Some(child_mut) = node.child_mut(0) {
                *child_mut = PlanNode::Duplicate(crate::optimize::plan::node::Duplicate {
                    inner: Box::new(child),
                });
            }
            return Ok(introduced + 1);
        }

        let mut introduced = 0;
        for idx in 0..node.child_count() {
            if let Some(child) = node.child_mut(idx) {
                introduced += self.insert_duplicates_across_split_blocks(child)?;
            }
        }
        Ok(introduced)
    }
}
pub fn function_from_promql_name(name: &str) -> Option<Function> {
    match name {
        "unknown" => Some(Function::UNKNOWN),
        "adaptive_metrics_reserved_1" => Some(Function::ADAPTIVE_METRICS_RESERVED_1),
        "adaptive_metrics_reserved_2" => Some(Function::ADAPTIVE_METRICS_RESERVED_2),
        "abs" => Some(Function::ABS),
        "absent" => Some(Function::ABSENT),
        "absent_over_time" => Some(Function::ABSENT_OVER_TIME),
        "acos" => Some(Function::ACOS),
        "acosh" => Some(Function::ACOSH),
        "asin" => Some(Function::ASIN),
        "asinh" => Some(Function::ASINH),
        "atan" => Some(Function::ATAN),
        "atanh" => Some(Function::ATANH),
        "avg_over_time" => Some(Function::AVG_OVER_TIME),
        "ceil" => Some(Function::CEIL),
        "changes" => Some(Function::CHANGES),
        "clamp" => Some(Function::CLAMP),
        "clamp_max" => Some(Function::CLAMP_MAX),
        "clamp_min" => Some(Function::CLAMP_MIN),
        "cos" => Some(Function::COS),
        "cosh" => Some(Function::COSH),
        "count_over_time" => Some(Function::COUNT_OVER_TIME),
        "days_in_month" => Some(Function::DAYS_IN_MONTH),
        "day_of_month" => Some(Function::DAY_OF_MONTH),
        "day_of_week" => Some(Function::DAY_OF_WEEK),
        "day_of_year" => Some(Function::DAY_OF_YEAR),
        "deg" => Some(Function::DEG),
        "delta" => Some(Function::DELTA),
        "deriv" => Some(Function::DERIV),
        "double_exponential_smoothing" => Some(Function::DOUBLE_EXPONENTIAL_SMOOTHING),
        "exp" => Some(Function::EXP),
        "first_over_time" => Some(Function::FIRST_OVER_TIME),
        "floor" => Some(Function::FLOOR),
        "histogram_avg" => Some(Function::HISTOGRAM_AVG),
        "histogram_count" => Some(Function::HISTOGRAM_COUNT),
        "histogram_fraction" => Some(Function::HISTOGRAM_FRACTION),
        "histogram_quantile" => Some(Function::HISTOGRAM_QUANTILE),
        "histogram_quantiles" => Some(Function::HISTOGRAM_QUANTILES),
        "histogram_stddev" => Some(Function::HISTOGRAM_STDDEV),
        "histogram_stdvar" => Some(Function::HISTOGRAM_STDVAR),
        "histogram_sum" => Some(Function::HISTOGRAM_SUM),
        "hour" => Some(Function::HOUR),
        "idelta" => Some(Function::IDELTA),
        "increase" => Some(Function::INCREASE),
        "info" => Some(Function::INFO),
        "irate" => Some(Function::IRATE),
        "label_join" => Some(Function::LABEL_JOIN),
        "label_replace" => Some(Function::LABEL_REPLACE),
        "last_over_time" => Some(Function::LAST_OVER_TIME),
        "ln" => Some(Function::LN),
        "log10" => Some(Function::LOG10),
        "log2" => Some(Function::LOG2),
        "mad_over_time" => Some(Function::MAD_OVER_TIME),
        "max_of" => Some(Function::MAX_OF),
        "max_over_time" => Some(Function::MAX_OVER_TIME),
        "minute" => Some(Function::MINUTE),
        "min_of" => Some(Function::MIN_OF),
        "min_over_time" => Some(Function::MIN_OVER_TIME),
        "month" => Some(Function::MONTH),
        "pi" => Some(Function::PI),
        "predict_linear" => Some(Function::PREDICT_LINEAR),
        "present_over_time" => Some(Function::PRESENT_OVER_TIME),
        "quantile_over_time" => Some(Function::QUANTILE_OVER_TIME),
        "rad" => Some(Function::RAD),
        "rate" => Some(Function::RATE),
        "resets" => Some(Function::RESETS),
        "round" => Some(Function::ROUND),
        "scalar" => Some(Function::SCALAR),
        "sgn" => Some(Function::SGN),
        "sharding_avg" => Some(Function::SHARDING_AVG),
        "__sharded_concat__" => Some(Function::SHARDING_CONCAT),
        "sin" => Some(Function::SIN),
        "sinh" => Some(Function::SINH),
        "sort" => Some(Function::SORT),
        "sort_by_label" => Some(Function::SORT_BY_LABEL),
        "sort_by_label_desc" => Some(Function::SORT_BY_LABEL_DESC),
        "sort_desc" => Some(Function::SORT_DESC),
        "sqrt" => Some(Function::SQRT),
        "stddev_over_time" => Some(Function::STDDEV_OVER_TIME),
        "stdvar_over_time" => Some(Function::STDVAR_OVER_TIME),
        "sum_over_time" => Some(Function::SUM_OVER_TIME),
        "tan" => Some(Function::TAN),
        "tanh" => Some(Function::TANH),
        "time" => Some(Function::TIME),
        "timestamp" => Some(Function::TIMESTAMP),
        "ts_of_first_over_time" => Some(Function::TS_OF_FIRST_OVER_TIME),
        "ts_of_last_over_time" => Some(Function::TS_OF_LAST_OVER_TIME),
        "ts_of_max_over_time" => Some(Function::TS_OF_MAX_OVER_TIME),
        "ts_of_min_over_time" => Some(Function::TS_OF_MIN_OVER_TIME),
        "vector" => Some(Function::VECTOR),
        "year" => Some(Function::YEAR),
        _ => None,
    }
}

pub fn function_from_proto(function: i32) -> Option<Function> {
    use mimir_proto::streamingpromqlpb::functions::Function as ProtoFunction;
    let function = ProtoFunction::try_from(function).ok()?;
    match function {
        ProtoFunction::FUNCTION_UNKNOWN => Some(Function::UNKNOWN),
        ProtoFunction::FUNCTION_ABS => Some(Function::ABS),
        ProtoFunction::FUNCTION_ABSENT => Some(Function::ABSENT),
        ProtoFunction::FUNCTION_ABSENT_OVER_TIME => Some(Function::ABSENT_OVER_TIME),
        ProtoFunction::FUNCTION_ACOS => Some(Function::ACOS),
        ProtoFunction::FUNCTION_ACOSH => Some(Function::ACOSH),
        ProtoFunction::FUNCTION_ASIN => Some(Function::ASIN),
        ProtoFunction::FUNCTION_ASINH => Some(Function::ASINH),
        ProtoFunction::FUNCTION_ATAN => Some(Function::ATAN),
        ProtoFunction::FUNCTION_ATANH => Some(Function::ATANH),
        ProtoFunction::FUNCTION_AVG_OVER_TIME => Some(Function::AVG_OVER_TIME),
        ProtoFunction::FUNCTION_CEIL => Some(Function::CEIL),
        ProtoFunction::FUNCTION_CHANGES => Some(Function::CHANGES),
        ProtoFunction::FUNCTION_CLAMP => Some(Function::CLAMP),
        ProtoFunction::FUNCTION_CLAMP_MAX => Some(Function::CLAMP_MAX),
        ProtoFunction::FUNCTION_CLAMP_MIN => Some(Function::CLAMP_MIN),
        ProtoFunction::FUNCTION_COS => Some(Function::COS),
        ProtoFunction::FUNCTION_COSH => Some(Function::COSH),
        ProtoFunction::FUNCTION_COUNT_OVER_TIME => Some(Function::COUNT_OVER_TIME),
        ProtoFunction::FUNCTION_DAYS_IN_MONTH => Some(Function::DAYS_IN_MONTH),
        ProtoFunction::FUNCTION_DAY_OF_MONTH => Some(Function::DAY_OF_MONTH),
        ProtoFunction::FUNCTION_DAY_OF_WEEK => Some(Function::DAY_OF_WEEK),
        ProtoFunction::FUNCTION_DAY_OF_YEAR => Some(Function::DAY_OF_YEAR),
        ProtoFunction::FUNCTION_DEG => Some(Function::DEG),
        ProtoFunction::FUNCTION_DELTA => Some(Function::DELTA),
        ProtoFunction::FUNCTION_DERIV => Some(Function::DERIV),
        ProtoFunction::FUNCTION_DOUBLE_EXPONENTIAL_SMOOTHING => {
            Some(Function::DOUBLE_EXPONENTIAL_SMOOTHING)
        }
        ProtoFunction::FUNCTION_EXP => Some(Function::EXP),
        ProtoFunction::FUNCTION_FIRST_OVER_TIME => Some(Function::FIRST_OVER_TIME),
        ProtoFunction::FUNCTION_FLOOR => Some(Function::FLOOR),
        ProtoFunction::FUNCTION_HISTOGRAM_AVG => Some(Function::HISTOGRAM_AVG),
        ProtoFunction::FUNCTION_HISTOGRAM_COUNT => Some(Function::HISTOGRAM_COUNT),
        ProtoFunction::FUNCTION_HISTOGRAM_FRACTION => Some(Function::HISTOGRAM_FRACTION),
        ProtoFunction::FUNCTION_HISTOGRAM_QUANTILE => Some(Function::HISTOGRAM_QUANTILE),
        ProtoFunction::FUNCTION_HISTOGRAM_QUANTILES => Some(Function::HISTOGRAM_QUANTILES),
        ProtoFunction::FUNCTION_HISTOGRAM_STDDEV => Some(Function::HISTOGRAM_STDDEV),
        ProtoFunction::FUNCTION_HISTOGRAM_STDVAR => Some(Function::HISTOGRAM_STDVAR),
        ProtoFunction::FUNCTION_HISTOGRAM_SUM => Some(Function::HISTOGRAM_SUM),
        ProtoFunction::FUNCTION_HOUR => Some(Function::HOUR),
        ProtoFunction::FUNCTION_IDELTA => Some(Function::IDELTA),
        ProtoFunction::FUNCTION_INCREASE => Some(Function::INCREASE),
        ProtoFunction::FUNCTION_INFO => Some(Function::INFO),
        ProtoFunction::FUNCTION_IRATE => Some(Function::IRATE),
        ProtoFunction::FUNCTION_LABEL_JOIN => Some(Function::LABEL_JOIN),
        ProtoFunction::FUNCTION_LABEL_REPLACE => Some(Function::LABEL_REPLACE),
        ProtoFunction::FUNCTION_LAST_OVER_TIME => Some(Function::LAST_OVER_TIME),
        ProtoFunction::FUNCTION_LN => Some(Function::LN),
        ProtoFunction::FUNCTION_LOG10 => Some(Function::LOG10),
        ProtoFunction::FUNCTION_LOG2 => Some(Function::LOG2),
        ProtoFunction::FUNCTION_MAD_OVER_TIME => Some(Function::MAD_OVER_TIME),
        ProtoFunction::FUNCTION_MAX_OF => Some(Function::MAX_OF),
        ProtoFunction::FUNCTION_MAX_OVER_TIME => Some(Function::MAX_OVER_TIME),
        ProtoFunction::FUNCTION_MINUTE => Some(Function::MINUTE),
        ProtoFunction::FUNCTION_MIN_OF => Some(Function::MIN_OF),
        ProtoFunction::FUNCTION_MIN_OVER_TIME => Some(Function::MIN_OVER_TIME),
        ProtoFunction::FUNCTION_MONTH => Some(Function::MONTH),
        ProtoFunction::FUNCTION_PREDICT_LINEAR => Some(Function::PREDICT_LINEAR),
        ProtoFunction::FUNCTION_PRESENT_OVER_TIME => Some(Function::PRESENT_OVER_TIME),
        ProtoFunction::FUNCTION_QUANTILE_OVER_TIME => Some(Function::QUANTILE_OVER_TIME),
        ProtoFunction::FUNCTION_RAD => Some(Function::RAD),
        ProtoFunction::FUNCTION_RATE => Some(Function::RATE),
        ProtoFunction::FUNCTION_RESETS => Some(Function::RESETS),
        ProtoFunction::FUNCTION_ROUND => Some(Function::ROUND),
        ProtoFunction::FUNCTION_SGN => Some(Function::SGN),
        ProtoFunction::FUNCTION_SIN => Some(Function::SIN),
        ProtoFunction::FUNCTION_SINH => Some(Function::SINH),
        ProtoFunction::FUNCTION_SORT => Some(Function::SORT),
        ProtoFunction::FUNCTION_SORT_BY_LABEL => Some(Function::SORT_BY_LABEL),
        ProtoFunction::FUNCTION_SORT_BY_LABEL_DESC => Some(Function::SORT_BY_LABEL_DESC),
        ProtoFunction::FUNCTION_SORT_DESC => Some(Function::SORT_DESC),
        ProtoFunction::FUNCTION_SQRT => Some(Function::SQRT),
        ProtoFunction::FUNCTION_STDDEV_OVER_TIME => Some(Function::STDDEV_OVER_TIME),
        ProtoFunction::FUNCTION_STDVAR_OVER_TIME => Some(Function::STDVAR_OVER_TIME),
        ProtoFunction::FUNCTION_SUM_OVER_TIME => Some(Function::SUM_OVER_TIME),
        ProtoFunction::FUNCTION_TAN => Some(Function::TAN),
        ProtoFunction::FUNCTION_TANH => Some(Function::TANH),
        ProtoFunction::FUNCTION_TIMESTAMP => Some(Function::TIMESTAMP),
        ProtoFunction::FUNCTION_TS_OF_FIRST_OVER_TIME => Some(Function::TS_OF_FIRST_OVER_TIME),
        ProtoFunction::FUNCTION_TS_OF_LAST_OVER_TIME => Some(Function::TS_OF_LAST_OVER_TIME),
        ProtoFunction::FUNCTION_TS_OF_MAX_OVER_TIME => Some(Function::TS_OF_MAX_OVER_TIME),
        ProtoFunction::FUNCTION_TS_OF_MIN_OVER_TIME => Some(Function::TS_OF_MIN_OVER_TIME),
        ProtoFunction::FUNCTION_VECTOR => Some(Function::VECTOR),
        ProtoFunction::FUNCTION_YEAR => Some(Function::YEAR),
        ProtoFunction::FUNCTION_PI => Some(Function::PI),
        ProtoFunction::FUNCTION_SCALAR => Some(Function::SCALAR),
        ProtoFunction::FUNCTION_TIME => Some(Function::TIME),
        ProtoFunction::FUNCTION_ADAPTIVE_METRICS_RESERVED_1 => {
            Some(Function::ADAPTIVE_METRICS_RESERVED_1)
        }
        ProtoFunction::FUNCTION_ADAPTIVE_METRICS_RESERVED_2 => {
            Some(Function::ADAPTIVE_METRICS_RESERVED_2)
        }
        ProtoFunction::FUNCTION_SHARDING_CONCAT => Some(Function::SHARDING_CONCAT),
        ProtoFunction::FUNCTION_SHARDING_AVG => Some(Function::SHARDING_AVG),
    }
}
