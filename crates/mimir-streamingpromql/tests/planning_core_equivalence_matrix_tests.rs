#![allow(clippy::unwrap_used)]
//! Ports of upstream planning/core equivalence tests.

#![allow(dead_code, clippy::too_many_arguments, clippy::type_complexity)]
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core.

#[allow(dead_code, unused_imports)]
mod planning_test_helpers;

use mimir_proto::compat::LabelAdapter;
use mimir_proto::streamingpromqlpb::core::{
    BinaryOperation, PositionRange, SubsetMatchers, VectorMatchFillValues, VectorMatching,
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

#[test]
fn upstream_planning_core_test_matrix_selector_equivalence() {
    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    let base = || {
        matrix_at(
            pos_copy(&p12),
            "__name__",
            0,
            60_000,
            0,
            None,
            false,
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
            Box::new(matrix_at(
                pos_copy(&p34),
                "__name__",
                0,
                60_000,
                0,
                None,
                false,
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
            "different range",
            Box::new(base()),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                120_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "different offset",
            Box::new(base()),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                3_600_000,
                None,
                false,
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
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                Some(123),
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "both with different timestamps",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                Some(123),
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                Some(456),
                false,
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
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name_2__",
                0,
                60_000,
                0,
                None,
                false,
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
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "selectors with different value",
            Box::new(base()),
            Box::new({
                let mut node = base();
                node.details.matchers[0].value = "bar".to_string();
                node
            }),
            false,
        ),
        (
            "one with skipping histogram buckets enabled, one without",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                None,
                true,
                false,
                false,
                false,
                Vec::new(),
            )),
            true,
        ),
        (
            "one with smoothed and one without",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                true,
                false,
                false,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "both smoothed",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                true,
                false,
                false,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                true,
                false,
                false,
                Vec::new(),
            )),
            true,
        ),
        (
            "neither smoothed",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            true,
        ),
        (
            "one with anchored and one without",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                true,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "both anchored",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                true,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                true,
                Vec::new(),
            )),
            true,
        ),
        (
            "neither anchored",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                Vec::new(),
            )),
            true,
        ),
        (
            "same wrapping smoothed",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                true,
                true,
                false,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                true,
                true,
                false,
                Vec::new(),
            )),
            true,
        ),
        (
            "one function wrapping smoothed",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                true,
                true,
                false,
                Vec::new(),
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                1,
                60_000,
                0,
                None,
                false,
                true,
                false,
                false,
                Vec::new(),
            )),
            false,
        ),
        (
            "same subsets",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                vec![subset("prod")],
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                vec![subset("prod")],
            )),
            true,
        ),
        (
            "different subsets",
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                vec![subset("prod")],
            )),
            Box::new(matrix_at(
                pos_copy(&p12),
                "__name__",
                0,
                60_000,
                0,
                None,
                false,
                false,
                false,
                false,
                vec![subset("test")],
            )),
            false,
        ),
    ]);
}

// Upstream: pkg/streamingpromql/planning/core/subquery_test.go::TestSubquery_Equivalence
#[test]
fn upstream_planning_core_test_subquery_equivalence() {
    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    let base = || subquery_at(pos_copy(&p12), 60_000, 20_000, 0, None, 12.0);
    check(vec![
        ("identical", Box::new(base()), Box::new(base()), true),
        (
            "different expression position",
            Box::new(base()),
            Box::new(subquery_at(pos_copy(&p34), 60_000, 20_000, 0, None, 12.0)),
            true,
        ),
        (
            "different type",
            Box::new(base()),
            Box::new(number_at(12.0, pos_copy(&p12))),
            false,
        ),
        (
            "different child node",
            Box::new(base()),
            Box::new(subquery_at(pos_copy(&p12), 60_000, 20_000, 0, None, 13.0)),
            true,
        ),
        (
            "different range",
            Box::new(base()),
            Box::new(subquery_at(pos_copy(&p12), 120_000, 20_000, 0, None, 12.0)),
            false,
        ),
        (
            "different step",
            Box::new(base()),
            Box::new(subquery_at(pos_copy(&p12), 60_000, 10_000, 0, None, 12.0)),
            false,
        ),
        (
            "different offset",
            Box::new(base()),
            Box::new(subquery_at(
                pos_copy(&p12),
                60_000,
                20_000,
                3_600_000,
                None,
                12.0,
            )),
            false,
        ),
        (
            "one with timestamp, one without",
            Box::new(base()),
            Box::new(subquery_at(
                pos_copy(&p12),
                60_000,
                20_000,
                0,
                Some(123),
                12.0,
            )),
            false,
        ),
        (
            "both with different timestamps",
            Box::new(subquery_at(
                pos_copy(&p12),
                60_000,
                20_000,
                0,
                Some(123),
                12.0,
            )),
            Box::new(subquery_at(
                pos_copy(&p12),
                60_000,
                20_000,
                0,
                Some(456),
                12.0,
            )),
            false,
        ),
    ]);
}
