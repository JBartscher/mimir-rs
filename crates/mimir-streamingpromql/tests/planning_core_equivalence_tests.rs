#![allow(clippy::unwrap_used)]
//! Ports of upstream planning/core equivalence tests.

#![allow(dead_code, clippy::too_many_arguments, clippy::type_complexity)]
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core.

#[allow(dead_code, unused_imports)]
mod planning_test_helpers;

use mimir_proto::compat::LabelAdapter;
use mimir_proto::streamingpromqlpb::core::{
    BinaryOperation, PositionRange, SubsetMatchers, UnaryOperation, VectorMatchFillValues,
    VectorMatching,
};
use mimir_proto::streamingpromqlpb::functions::Function;
use mimir_streamingpromql::planning::core::{
    BinaryExpression, FunctionCall, MatrixSelector, NumberLiteral, StringLiteral, Subquery,
    VectorSelector,
};
use mimir_streamingpromql::planning::Node;
use planning_test_helpers::*;

fn pos(start: i64, end: i64) -> PositionRange {
    PositionRange { start, end }
}

fn pos_copy(p: &PositionRange) -> PositionRange {
    PositionRange {
        start: p.start,
        end: p.end,
    }
}

fn number_at(value: f64, position: PositionRange) -> NumberLiteral {
    let mut node = number_literal(value);
    node.details.expression_position = position;
    node
}

fn string_at(value: &str, position: PositionRange) -> StringLiteral {
    let mut node = string_literal(value);
    node.details.expression_position = position;
    node
}

fn check(cases: Vec<(&str, Box<dyn Node>, Box<dyn Node>, bool)>) {
    for (name, a, b, expected) in cases {
        assert_eq!(
            expected,
            a.equivalent_to_ignoring_hints_and_children(b.as_ref()),
            "{name}: a vs b"
        );
        assert_eq!(
            expected,
            b.equivalent_to_ignoring_hints_and_children(a.as_ref()),
            "{name}: b vs a"
        );
        assert!(
            a.equivalent_to_ignoring_hints_and_children(a.as_ref()),
            "{name}: a vs a"
        );
        assert!(
            b.equivalent_to_ignoring_hints_and_children(b.as_ref()),
            "{name}: b vs b"
        );
    }
}

fn function_at(
    function_kind: Function,
    position: PositionRange,
    absent_labels: Vec<LabelAdapter>,
    arg_value: f64,
) -> FunctionCall {
    let mut node = function(
        function_kind,
        vec![Box::new(number_at(arg_value, pos_copy(&position))) as Box<dyn Node>],
    );
    node.details.expression_position = position;
    node.details.absent_labels = absent_labels;
    node
}

fn vector_at(
    position: PositionRange,
    name: &str,
    match_type: i64,
    offset_ms: i64,
    timestamp_ms: Option<i64>,
    return_sample_timestamps: bool,
    skip_histogram_buckets: bool,
    smoothed: bool,
    subsets: Vec<SubsetMatchers>,
) -> VectorSelector {
    let mut node = vector_selector(vec![matcher(match_type, name, "foo")]);
    node.details.expression_position = pos_copy(&position);
    node.details.offset = dur(offset_ms);
    if let Some(ts_ms) = timestamp_ms {
        node.details.timestamp = ts(ts_ms);
    }
    node.details.return_sample_timestamps = return_sample_timestamps;
    node.details.skip_histogram_buckets = skip_histogram_buckets;
    node.details.smoothed = smoothed;
    node.details.subsets = subsets;
    node
}

fn matrix_at(
    position: PositionRange,
    name: &str,
    match_type: i64,
    range_ms: i64,
    offset_ms: i64,
    timestamp_ms: Option<i64>,
    skip_histogram_buckets: bool,
    smoothed: bool,
    counter_aware: bool,
    anchored: bool,
    subsets: Vec<SubsetMatchers>,
) -> MatrixSelector {
    let mut node = matrix_selector(vec![matcher(match_type, name, "foo")], range_ms);
    node.details.expression_position = pos_copy(&position);
    node.details.offset = dur(offset_ms);
    if let Some(ts_ms) = timestamp_ms {
        node.details.timestamp = ts(ts_ms);
    }
    node.details.skip_histogram_buckets = skip_histogram_buckets;
    node.details.smoothed = smoothed;
    node.details.counter_aware = counter_aware;
    node.details.anchored = anchored;
    node.details.subsets = subsets;
    node
}

fn subset(env: &str) -> SubsetMatchers {
    SubsetMatchers {
        filter: vec![eq_matcher("env", env)],
        all_matchers: Vec::new(),
    }
}

fn vm(card: i64, matching_labels: &[&str], on: bool, include: &[&str]) -> VectorMatching {
    VectorMatching {
        card,
        matching_labels: matching_labels.iter().map(|s| (*s).to_string()).collect(),
        on,
        include: include.iter().map(|s| (*s).to_string()).collect(),
        fill_values: VectorMatchFillValues::default(),
    }
}

fn binary_at(
    op: BinaryOperation,
    position: PositionRange,
    return_bool: bool,
    vector_matching: Option<VectorMatching>,
    lhs_value: f64,
    rhs_value: f64,
) -> BinaryExpression {
    let mut node = binary(
        op,
        Box::new(number_at(lhs_value, pos_copy(&position))),
        Box::new(number_at(rhs_value, pos_copy(&position))),
    );
    node.details.expression_position = position;
    node.details.return_bool = return_bool;
    node.details.vector_matching = vector_matching;
    node
}

fn subquery_at(
    position: PositionRange,
    range_ms: i64,
    step_ms: i64,
    offset_ms: i64,
    timestamp_ms: Option<i64>,
    inner_value: f64,
) -> Subquery {
    let mut node = subquery(
        Box::new(number_at(inner_value, pos_copy(&position))),
        range_ms,
        step_ms,
    );
    node.details.expression_position = position;
    node.details.offset = dur(offset_ms);
    if let Some(ts_ms) = timestamp_ms {
        node.details.timestamp = ts(ts_ms);
    }
    node
}

// Upstream: pkg/streamingpromql/planning/core/function_call_test.go::TestFunctionCall_Equivalence
#[test]
fn upstream_planning_core_test_function_call_equivalence() {
    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    let label = |name: &str, value: &str| {
        vec![LabelAdapter {
            name: name.to_string(),
            value: value.to_string(),
        }]
    };
    check(vec![
        (
            "identical without labels for absent()/absent_over_time()",
            Box::new(function_at(
                Function::FUNCTION_ABS,
                pos_copy(&p12),
                Vec::new(),
                12.0,
            )),
            Box::new(function_at(
                Function::FUNCTION_ABS,
                pos_copy(&p12),
                Vec::new(),
                12.0,
            )),
            true,
        ),
        (
            "identical with labels for absent()/absent_over_time()",
            Box::new(function_at(
                Function::FUNCTION_ABSENT,
                pos_copy(&p12),
                label("env", "prod"),
                12.0,
            )),
            Box::new(function_at(
                Function::FUNCTION_ABSENT,
                pos_copy(&p12),
                label("env", "prod"),
                12.0,
            )),
            true,
        ),
        (
            "different expression position",
            Box::new(function_at(
                Function::FUNCTION_ABS,
                pos_copy(&p12),
                Vec::new(),
                12.0,
            )),
            Box::new(function_at(
                Function::FUNCTION_ABS,
                pos_copy(&p34),
                Vec::new(),
                12.0,
            )),
            true,
        ),
        (
            "different function",
            Box::new(function_at(
                Function::FUNCTION_ABS,
                pos_copy(&p12),
                Vec::new(),
                12.0,
            )),
            Box::new(function_at(
                Function::FUNCTION_ACOS,
                pos_copy(&p12),
                Vec::new(),
                12.0,
            )),
            false,
        ),
        (
            "different type",
            Box::new(function_at(
                Function::FUNCTION_ABS,
                pos_copy(&p12),
                Vec::new(),
                12.0,
            )),
            Box::new(number_at(12.0, pos_copy(&p12))),
            false,
        ),
        (
            "different children",
            Box::new(function_at(
                Function::FUNCTION_ABS,
                pos_copy(&p12),
                Vec::new(),
                12.0,
            )),
            Box::new(function_at(
                Function::FUNCTION_ABS,
                pos_copy(&p12),
                Vec::new(),
                13.0,
            )),
            true,
        ),
        (
            "different labels for absent()/absent_over_time()",
            Box::new(function_at(
                Function::FUNCTION_ABSENT,
                pos_copy(&p12),
                label("env", "prod"),
                12.0,
            )),
            Box::new(function_at(
                Function::FUNCTION_ABSENT,
                pos_copy(&p12),
                label("env", "test"),
                12.0,
            )),
            false,
        ),
    ]);
}

// Upstream: pkg/streamingpromql/planning/core/number_literal_test.go::TestNumberLiteral_Equivalence
#[test]
fn upstream_planning_core_test_number_literal_equivalence() {
    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    check(vec![
        (
            "identical",
            Box::new(number_at(12.0, pos_copy(&p12))),
            Box::new(number_at(12.0, pos_copy(&p12))),
            true,
        ),
        (
            "different expression position",
            Box::new(number_at(12.0, pos_copy(&p12))),
            Box::new(number_at(12.0, pos_copy(&p34))),
            true,
        ),
        (
            "different value",
            Box::new(number_at(12.0, pos_copy(&p12))),
            Box::new(number_at(13.0, pos_copy(&p12))),
            false,
        ),
        (
            "different type",
            Box::new(number_at(12.0, pos_copy(&p12))),
            Box::new(string_at("abc", pos_copy(&p12))),
            false,
        ),
    ]);
}

// Upstream: pkg/streamingpromql/planning/core/string_literal_test.go::TestStringLiteral_Equivalence
#[test]
fn upstream_planning_core_test_string_literal_equivalence() {
    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    check(vec![
        (
            "identical",
            Box::new(string_at("abc", pos_copy(&p12))),
            Box::new(string_at("abc", pos_copy(&p12))),
            true,
        ),
        (
            "different expression position",
            Box::new(string_at("abc", pos_copy(&p12))),
            Box::new(string_at("abc", pos_copy(&p34))),
            true,
        ),
        (
            "different value",
            Box::new(string_at("abc", pos_copy(&p12))),
            Box::new(string_at("xyz", pos_copy(&p12))),
            false,
        ),
        (
            "different type",
            Box::new(string_at("abc", pos_copy(&p12))),
            Box::new(number_at(12.0, pos_copy(&p12))),
            false,
        ),
    ]);
}

// Upstream: pkg/streamingpromql/planning/core/unary_expression_test.go::TestUnaryExpression_Equivalence
#[test]
fn upstream_planning_core_test_unary_expression_equivalence() {
    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    let unary_at = |op: UnaryOperation, position: PositionRange, inner: f64| {
        let mut node = unary(op, Box::new(number_at(inner, pos_copy(&position))));
        node.details.expression_position = position;
        node
    };
    check(vec![
        (
            "identical",
            Box::new(unary_at(UnaryOperation::UNARY_SUB, pos_copy(&p12), 12.0)),
            Box::new(unary_at(UnaryOperation::UNARY_SUB, pos_copy(&p12), 12.0)),
            true,
        ),
        (
            "different expression position",
            Box::new(unary_at(UnaryOperation::UNARY_SUB, pos_copy(&p12), 12.0)),
            Box::new(unary_at(UnaryOperation::UNARY_SUB, pos_copy(&p34), 12.0)),
            true,
        ),
        (
            "different operation",
            Box::new(unary_at(UnaryOperation::UNARY_SUB, pos_copy(&p12), 12.0)),
            Box::new(unary_at(
                UnaryOperation::UNARY_UNKNOWN,
                pos_copy(&p12),
                12.0,
            )),
            false,
        ),
        (
            "different type",
            Box::new(unary_at(UnaryOperation::UNARY_SUB, pos_copy(&p12), 12.0)),
            Box::new(number_at(12.0, pos_copy(&p12))),
            false,
        ),
        (
            "different child node",
            Box::new(unary_at(UnaryOperation::UNARY_SUB, pos_copy(&p12), 12.0)),
            Box::new(unary_at(UnaryOperation::UNARY_SUB, pos_copy(&p12), 13.0)),
            true,
        ),
    ]);
}

// Upstream: pkg/streamingpromql/planning/core/vector_selector_test.go::TestVectorSelector_Equivalence
#[test]
fn upstream_planning_core_test_vector_selector_equivalence() {
    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    let base = || {
        vector_at(
            pos_copy(&p12),
            "__name__",
            0,
            0,
            None,
            false,
            false,
            false,
            Vec::new(),
        )
    };
    check(vec![
        ("identical", Box::new(base()), Box::new(base()), true),
        (
            "different expression position",
            Box::new(base()),
            Box::new(vector_at(
                pos_copy(&p34),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            true,
        ),
        (
            "different type",
            Box::new(base()),
            Box::new(number_at(12.0, pos_copy(&p12))),
            false,
        ),
        (
            "different offset",
            Box::new(base()),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                3_600_000,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "one with timestamp, one without",
            Box::new(base()),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                Some(123),
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "both with different timestamps",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                Some(123),
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                Some(456),
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "selectors with different name",
            Box::new(base()),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name_2__",
                0,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "selectors with different type",
            Box::new(base()),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                1,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "selectors with different value",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new({
                let mut node = base();
                node.details.matchers[0].value = "bar".to_string();
                node
            }),
            false,
        ),
        (
            "one returning sample timestamps, one not",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                true,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "one with skipping histogram buckets enabled, one without",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                true,
                false,
                Vec::new(),
            )),
            true,
        ),
        (
            "one with smoothed and one without",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                true,
                Vec::new(),
            )),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "both smoothed",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                true,
                Vec::new(),
            )),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                true,
                Vec::new(),
            )),
            true,
        ),
        (
            "both not smoothed",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                Vec::new(),
            )),
            true,
        ),
        (
            "same subsets",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                vec![subset("prod")],
            )),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                vec![subset("prod")],
            )),
            true,
        ),
        (
            "different subsets",
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                vec![subset("prod")],
            )),
            Box::new(vector_at(
                pos_copy(&p12),
                "__name__",
                0,
                0,
                None,
                false,
                false,
                false,
                vec![subset("test")],
            )),
            false,
        ),
    ]);
}

// Upstream: pkg/streamingpromql/planning/core/matrix_selector_test.go::TestMatrixSelector_Equivalence
