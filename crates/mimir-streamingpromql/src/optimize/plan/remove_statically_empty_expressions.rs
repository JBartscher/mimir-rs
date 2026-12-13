//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions.go.

use std::collections::BTreeMap;

use crate::optimize::plan::kinds::{BinaryOperation, Function, ValueType};
use crate::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryPlan, QueryPlanVersion, METRIC_NAME_LABEL,
};
use crate::optimize::plan::node::PlanNode;
use crate::optimize::plan::QueryPlanOptimizationPass;

pub const ERR_INVALID_FUNCTION_ARGS: &str = "invalid function arguments";
pub const ERR_UNKNOWN_FUNCTION: &str = "unknown function";

#[derive(Default)]
pub struct RemoveStaticallyEmptyExpressionsOptimizationPass {
    pub attempts: u64,
    pub modified: u64,
}

impl RemoveStaticallyEmptyExpressionsOptimizationPass {
    pub fn new() -> Self {
        Self::default()
    }

    fn apply_node(
        &mut self,
        node: &mut PlanNode,
        params: &QueryParameters,
    ) -> Result<(Option<PlanNode>, bool), String> {
        let child_params = child_parameters(node, params);
        let mut modified = false;
        for idx in 0..node.child_count() {
            let Some(mut child) = node.child(idx).cloned() else {
                continue;
            };
            let (replacement, modified_in_child) = self.apply_node(&mut child, &child_params)?;
            modified |= modified_in_child;
            node.replace_child(idx, replacement.unwrap_or(child))?;
        }

        if let Some((empty, matrix)) = is_always_empty_selector(node) {
            if empty {
                return Ok((
                    Some(PlanNode::NoOp(crate::optimize::plan::node::NoOp {
                        inner: Box::new(PlanNode::VectorSelector(
                            crate::optimize::plan::node::VectorSelector {
                                matchers: Vec::new(),
                                timestamp_ms: None,
                                offset_ms: 0,
                                skip_histogram_buckets: false,
                                return_sample_timestamps: false,
                                return_sample_timestamps_preserve_histograms: false,
                                smoothed: false,
                                subsets: Vec::new(),
                            },
                        )),
                        matrix,
                    })),
                    true,
                ));
            }
        }

        if is_always_empty(node, params)? {
            return Ok((Some(create_no_op_replacement(node)?), true));
        }

        if let Some(replacement) = simplify(node) {
            return Ok((Some(replacement), true));
        }

        Ok((None, modified))
    }
}

impl QueryPlanOptimizationPass for RemoveStaticallyEmptyExpressionsOptimizationPass {
    fn name(&self) -> &str {
        "Remove statically empty expressions"
    }

    fn apply(
        &mut self,
        mut plan: QueryPlan,
        maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        if maximum_supported_query_plan_version < QueryPlanVersion::V10 {
            return Ok(plan);
        }
        self.attempts += 1;
        let params = plan.parameters.clone();
        let (replacement, modified) = self.apply_node(&mut plan.root, &params)?;
        if let Some(replacement) = replacement {
            plan.root = replacement;
        }
        if modified {
            self.modified += 1;
        }
        Ok(plan)
    }
}

pub fn child_parameters(parent: &PlanNode, params: &QueryParameters) -> QueryParameters {
    let mut child = params.clone();
    child.time_range = parent.children_time_range(&params.time_range);
    child
}

pub fn is_always_empty_selector(node: &PlanNode) -> Option<(bool, bool)> {
    match unwrap(node) {
        PlanNode::MatrixSelector(m) => Some((has_conflicting_equals_matchers(&m.matchers), true)),
        PlanNode::VectorSelector(v) => Some((has_conflicting_equals_matchers(&v.matchers), false)),
        _ => None,
    }
}

pub fn is_always_empty(node: &PlanNode, params: &QueryParameters) -> Result<bool, String> {
    let node = unwrap(node);
    let child_params = child_parameters(node, params);
    match node {
        PlanNode::NoOp(_) => Ok(true),
        PlanNode::AggregateExpression(n) => is_always_empty(&n.inner, &child_params),
        PlanNode::BinaryExpression(n) => is_always_empty_binary_expression(n, params),
        PlanNode::FunctionCall(n) => is_always_empty_function_call(n, params),
        PlanNode::UnaryExpression(n) => is_always_empty(&n.inner, &child_params),
        PlanNode::Subquery(n) => is_always_empty(&n.inner, &child_params),
        _ => Ok(false),
    }
}

pub fn is_always_empty_function_call(
    node: &crate::optimize::plan::node::FunctionCall,
    params: &QueryParameters,
) -> Result<bool, String> {
    let child_params = child_parameters(&PlanNode::FunctionCall(node.clone()), params);
    let first_arg_empty = || -> Result<bool, String> {
        let arg = node.args.first().ok_or_else(|| {
            format!(
                "{ERR_INVALID_FUNCTION_ARGS}: expected at least one argument in call to {}, got 0 (this is a bug)",
                node.function.promql_name()
            )
        })?;
        is_always_empty(arg, &child_params)
    };
    match node.function {
        Function::ABS
        | Function::ADAPTIVE_METRICS_RESERVED_1
        | Function::ADAPTIVE_METRICS_RESERVED_2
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
        | Function::DEG
        | Function::DELTA
        | Function::DERIV
        | Function::DOUBLE_EXPONENTIAL_SMOOTHING
        | Function::EXP
        | Function::FIRST_OVER_TIME
        | Function::FLOOR
        | Function::HISTOGRAM_AVG
        | Function::HISTOGRAM_COUNT
        | Function::HISTOGRAM_STDDEV
        | Function::HISTOGRAM_STDVAR
        | Function::HISTOGRAM_SUM
        | Function::IDELTA
        | Function::INCREASE
        | Function::INFO
        | Function::IRATE
        | Function::LABEL_JOIN
        | Function::LABEL_REPLACE
        | Function::LAST_OVER_TIME
        | Function::LN
        | Function::LOG10
        | Function::LOG2
        | Function::MAD_OVER_TIME
        | Function::MAX_OVER_TIME
        | Function::MIN_OVER_TIME
        | Function::PREDICT_LINEAR
        | Function::PRESENT_OVER_TIME
        | Function::RAD
        | Function::RATE
        | Function::RESETS
        | Function::ROUND
        | Function::SGN
        | Function::SIN
        | Function::SINH
        | Function::SHARDING_AVG
        | Function::SORT
        | Function::SORT_BY_LABEL
        | Function::SORT_BY_LABEL_DESC
        | Function::SORT_DESC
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
        | Function::TS_OF_MIN_OVER_TIME => first_arg_empty(),
        Function::HISTOGRAM_QUANTILE | Function::QUANTILE_OVER_TIME => {
            let arg = node.args.get(1).ok_or_else(|| {
                format!(
                    "{ERR_INVALID_FUNCTION_ARGS}: expected at least two arguments in call to {}, got {} (this is a bug)",
                    node.function.promql_name(),
                    node.args.len()
                )
            })?;
            is_always_empty(arg, &child_params)
        }
        Function::HISTOGRAM_FRACTION => {
            let arg = node.args.get(2).ok_or_else(|| {
                format!(
                    "{ERR_INVALID_FUNCTION_ARGS}: expected at least three arguments in call to {}, got {} (this is a bug)",
                    node.function.promql_name(),
                    node.args.len()
                )
            })?;
            is_always_empty(arg, &child_params)
        }
        Function::HISTOGRAM_QUANTILES => {
            if node.args.len() < 3 {
                return Err(format!(
                    "{ERR_INVALID_FUNCTION_ARGS}: expected at least three arguments in call to {}, got {} (this is a bug)",
                    node.function.promql_name(),
                    node.args.len()
                ));
            }
            is_always_empty(&node.args[0], &child_params)
        }
        Function::SHARDING_CONCAT => {
            for arg in &node.args {
                if !is_always_empty(arg, &child_params)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Function::ABSENT
        | Function::ABSENT_OVER_TIME
        | Function::DAYS_IN_MONTH
        | Function::DAY_OF_MONTH
        | Function::DAY_OF_WEEK
        | Function::DAY_OF_YEAR
        | Function::HOUR
        | Function::MAX_OF
        | Function::MIN_OF
        | Function::MINUTE
        | Function::MONTH
        | Function::VECTOR
        | Function::YEAR
        | Function::PI
        | Function::SCALAR
        | Function::TIME => Ok(false),
        _ => Err(format!(
            "{ERR_UNKNOWN_FUNCTION}: function call {} is unexpected (this is a bug)",
            node.function.promql_name()
        )),
    }
}

pub fn has_conflicting_equals_matchers(matchers: &[LabelMatcher]) -> bool {
    let mut equals: BTreeMap<&str, &str> = BTreeMap::new();
    for matcher in matchers {
        if matcher.match_type != MatcherType::Equal {
            continue;
        }
        if let Some(previous) = equals.get(matcher.name.as_str()) {
            if *previous != matcher.value {
                return true;
            }
        }
        equals.insert(&matcher.name, &matcher.value);
    }
    false
}

fn is_always_empty_binary_expression(
    node: &crate::optimize::plan::node::BinaryExpression,
    params: &QueryParameters,
) -> Result<bool, String> {
    let child_params = child_parameters(&PlanNode::BinaryExpression(node.clone()), params);
    match node.op {
        BinaryOperation::Add
        | BinaryOperation::Atan2
        | BinaryOperation::Div
        | BinaryOperation::Mod
        | BinaryOperation::Mul
        | BinaryOperation::Pow
        | BinaryOperation::Sub => is_either_side_empty_with_fill(node, &child_params),
        BinaryOperation::Eqlc => {
            let (empty, matched) =
                constant_vector_comparison_empty(&PlanNode::BinaryExpression(node.clone()));
            if matched {
                return Ok(empty);
            }
            is_either_side_empty_with_fill(node, &child_params)
        }
        BinaryOperation::Land => is_either_side_empty(node, &child_params),
        BinaryOperation::Lor => Ok(is_always_empty(&node.lhs, &child_params)?
            && is_always_empty(&node.rhs, &child_params)?),
        BinaryOperation::Lunless => is_always_empty(&node.lhs, &child_params),
        BinaryOperation::Lss => {
            if is_always_empty_timestamp_comparison(&node.lhs, &node.rhs, false, &child_params)? {
                return Ok(true);
            }
            is_either_side_empty_with_fill(node, &child_params)
        }
        BinaryOperation::Lte => {
            if is_always_empty_timestamp_comparison(&node.lhs, &node.rhs, true, &child_params)? {
                return Ok(true);
            }
            is_either_side_empty_with_fill(node, &child_params)
        }
        BinaryOperation::Gtr => {
            if is_always_empty_timestamp_comparison(&node.rhs, &node.lhs, false, &child_params)? {
                return Ok(true);
            }
            is_either_side_empty_with_fill(node, &child_params)
        }
        BinaryOperation::Gte => {
            if is_always_empty_timestamp_comparison(&node.rhs, &node.lhs, true, &child_params)? {
                return Ok(true);
            }
            is_either_side_empty_with_fill(node, &child_params)
        }
        _ => Ok(false),
    }
}

fn is_either_side_empty(
    node: &crate::optimize::plan::node::BinaryExpression,
    child_params: &QueryParameters,
) -> Result<bool, String> {
    Ok(is_always_empty(&node.lhs, child_params)? || is_always_empty(&node.rhs, child_params)?)
}

fn is_either_side_empty_with_fill(
    node: &crate::optimize::plan::node::BinaryExpression,
    child_params: &QueryParameters,
) -> Result<bool, String> {
    let lhs_empty = is_always_empty(&node.lhs, child_params)?;
    let lhs_fill_set = node
        .vector_matching
        .as_ref()
        .is_some_and(|m| m.fill_values.lhs_set);
    if lhs_empty && !lhs_fill_set {
        return Ok(true);
    }
    let rhs_empty = is_always_empty(&node.rhs, child_params)?;
    let rhs_fill_set = node
        .vector_matching
        .as_ref()
        .is_some_and(|m| m.fill_values.rhs_set);
    Ok(rhs_empty && !rhs_fill_set)
}

pub fn is_always_empty_timestamp_comparison(
    timestamp_side: &PlanNode,
    constant_side: &PlanNode,
    inclusive: bool,
    params: &QueryParameters,
) -> Result<bool, String> {
    let Some(timestamp_call) = find_timestamp_call(timestamp_side) else {
        return Ok(false);
    };
    let Some(constant) = find_constant(constant_side) else {
        return Ok(false);
    };
    if timestamp_call.args.is_empty() {
        return Err("expected at least one argument in call to timestamp(), got 0".into());
    }

    let earliest = match timestamp_call.args.first() {
        Some(PlanNode::VectorSelector(selector)) => {
            let min_t = match selector.timestamp_ms {
                Some(ts) => ts - selector.offset_ms,
                None => params.time_range.start_t - selector.offset_ms - params.lookback_delta_ms,
            };
            min_t as f64
        }
        _ => params.time_range.start_t as f64,
    };
    let constant_ms = constant * 1000.0;
    Ok(if inclusive {
        earliest > constant_ms
    } else {
        earliest >= constant_ms
    })
}

pub fn find_timestamp_call(node: &PlanNode) -> Option<&crate::optimize::plan::node::FunctionCall> {
    match unwrap(node) {
        PlanNode::FunctionCall(f) if f.function == Function::TIMESTAMP => Some(f),
        _ => None,
    }
}

pub fn find_constant(node: &PlanNode) -> Option<f64> {
    match unwrap(node) {
        PlanNode::NumberLiteral(n) => Some(n.value),
        _ => None,
    }
}

pub fn find_constant_vector(node: &PlanNode) -> Option<f64> {
    match unwrap(node) {
        PlanNode::FunctionCall(f) if f.function == Function::VECTOR && f.args.len() == 1 => {
            find_constant(&f.args[0])
        }
        _ => None,
    }
}

pub fn constant_vector_comparison_empty(node: &PlanNode) -> (bool, bool) {
    let PlanNode::BinaryExpression(bin) = unwrap(node) else {
        return (false, false);
    };
    if bin.op != BinaryOperation::Eqlc {
        return (false, false);
    }
    if let Some(vector) = find_constant_vector(&bin.lhs) {
        if let Some(number) = find_constant(&bin.rhs) {
            return (vector != number, true);
        }
    }
    if let Some(vector) = find_constant_vector(&bin.rhs) {
        if let Some(number) = find_constant(&bin.lhs) {
            return (vector != number, true);
        }
    }
    (false, false)
}

pub fn simplify(node: &PlanNode) -> Option<PlanNode> {
    match node {
        PlanNode::DeduplicateAndMerge(d) => match d.inner.as_ref() {
            PlanNode::BinaryExpression(inner) if inner.op == BinaryOperation::Lor => {
                if matches!(inner.lhs.as_ref(), PlanNode::NoOp(_)) {
                    return Some((*inner.rhs).clone());
                }
                if matches!(inner.rhs.as_ref(), PlanNode::NoOp(_)) {
                    return Some((*inner.lhs).clone());
                }
                None
            }
            _ => None,
        },
        PlanNode::BinaryExpression(bin) => match bin.op {
            BinaryOperation::Lunless => {
                if matches!(bin.rhs.as_ref(), PlanNode::NoOp(_)) {
                    Some((*bin.lhs).clone())
                } else {
                    None
                }
            }
            BinaryOperation::Land => {
                let matching = bin.vector_matching.as_ref()?;
                if !matching.on || !matching.matching_labels.is_empty() {
                    return None;
                }
                let (empty, matched) = constant_vector_comparison_empty(&bin.rhs);
                if matched && !empty {
                    Some((*bin.lhs).clone())
                } else {
                    None
                }
            }
            _ => None,
        },
        _ => None,
    }
}

pub fn unwrap(mut node: &PlanNode) -> &PlanNode {
    loop {
        match node {
            PlanNode::DeduplicateAndMerge(n) => node = &n.inner,
            PlanNode::DropName(n) => node = &n.inner,
            PlanNode::EvaluationRoot(n) => node = &n.inner,
            PlanNode::StepInvariantExpression(n) => node = &n.inner,
            PlanNode::FunctionCall(n)
                if matches!(
                    n.function,
                    Function::ADAPTIVE_METRICS_RESERVED_1 | Function::ADAPTIVE_METRICS_RESERVED_2
                ) && !n.args.is_empty() =>
            {
                node = &n.args[0];
            }
            _ => return node,
        }
    }
}

fn create_no_op_replacement(node: &PlanNode) -> Result<PlanNode, String> {
    let matrix = match node.result_type()? {
        ValueType::Vector => false,
        ValueType::Matrix => true,
        other => return Err(format!("unsupported result type {other:?} for NoOp")),
    };
    Ok(PlanNode::NoOp(crate::optimize::plan::node::NoOp {
        inner: Box::new(PlanNode::VectorSelector(
            crate::optimize::plan::node::VectorSelector {
                matchers: Vec::new(),
                timestamp_ms: None,
                offset_ms: 0,
                skip_histogram_buckets: false,
                return_sample_timestamps: false,
                return_sample_timestamps_preserve_histograms: false,
                smoothed: false,
                subsets: Vec::new(),
            },
        )),
        matrix,
    }))
}

#[allow(dead_code)]
fn _keep_metric_name_used() {
    let _ = METRIC_NAME_LABEL;
}
