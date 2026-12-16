#![allow(clippy::unwrap_used)]
//! Ports of upstream planning/core aggregate and binary equivalence tests.

#![allow(clippy::type_complexity)]
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core.

#[allow(dead_code, unused_imports)]
mod planning_test_helpers;

use mimir_proto::streamingpromqlpb::core::{
    AggregationOperation, BinaryOperation, PositionRange, VectorMatchFillValues, VectorMatching,
};
use mimir_streamingpromql::planning::core::{AggregateExpression, BinaryExpression, NumberLiteral};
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

fn aggregate_at(
    op: AggregationOperation,
    position: PositionRange,
    grouping: &[&str],
    without: bool,
    inner_value: f64,
    param_value: Option<f64>,
) -> AggregateExpression {
    let mut node = aggregate(
        op,
        grouping,
        without,
        Box::new(number_at(inner_value, pos_copy(&position))),
        param_value.map(|value| Box::new(number_at(value, pos_copy(&position))) as Box<dyn Node>),
    );
    node.details.expression_position = position;
    node
}

fn vm(
    card: i64,
    matching_labels: &[&str],
    on: bool,
    include: &[&str],
    fill_values: VectorMatchFillValues,
) -> VectorMatching {
    VectorMatching {
        card,
        matching_labels: matching_labels.iter().map(|s| (*s).to_string()).collect(),
        on,
        include: include.iter().map(|s| (*s).to_string()).collect(),
        fill_values,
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

// Upstream: pkg/streamingpromql/planning/core/aggregate_expression_test.go::TestAggregateExpression_Equivalence
#[test]
fn upstream_planning_core_test_aggregate_expression_equivalence() {
    use AggregationOperation::*;

    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    check(vec![
        (
            "identical, no parameter or grouping labels",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            true,
        ),
        (
            "identical, has parameter",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                Some(2.0),
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                Some(2.0),
            )),
            true,
        ),
        (
            "identical, has grouping labels",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &["foo"],
                false,
                12.0,
                None,
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &["foo"],
                false,
                12.0,
                None,
            )),
            true,
        ),
        (
            "different expression position",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p34),
                &[],
                false,
                12.0,
                None,
            )),
            true,
        ),
        (
            "different operation",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            Box::new(aggregate_at(
                AGGREGATION_AVG,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            false,
        ),
        (
            "different type",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            Box::new(number_at(12.0, pos_copy(&p12))),
            false,
        ),
        (
            "different child node",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                13.0,
                None,
            )),
            true,
        ),
        (
            "different parameter child node",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                Some(2.0),
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                Some(3.0),
            )),
            true,
        ),
        (
            "one with parameter, one without",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                Some(2.0),
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            true,
        ),
        (
            "one with 'on', one with 'without'",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                false,
                12.0,
                None,
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &[],
                true,
                12.0,
                None,
            )),
            false,
        ),
        (
            "different grouping labels",
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &["foo"],
                false,
                12.0,
                None,
            )),
            Box::new(aggregate_at(
                AGGREGATION_COUNT,
                pos_copy(&p12),
                &["bar"],
                false,
                12.0,
                None,
            )),
            false,
        ),
    ]);
}

// Upstream: pkg/streamingpromql/planning/core/binary_expression_test.go::TestBinaryExpression_Equivalence
#[test]
fn upstream_planning_core_test_binary_expression_equivalence() {
    use BinaryOperation::*;

    let p12 = pos(1, 2);
    let p34 = pos(3, 4);
    let no_fill = VectorMatchFillValues::default();
    check(vec![
        (
            "identical, without vector matching",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            true,
        ),
        (
            "identical, has vector matching",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &[], false, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &[], false, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            true,
        ),
        (
            "different expression position",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p34),
                false,
                None,
                12.0,
                14.0,
            )),
            true,
        ),
        (
            "different operation",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_SUB,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            false,
        ),
        (
            "different type",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            Box::new(number_at(12.0, pos_copy(&p12))),
            false,
        ),
        (
            "different left-hand side",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                13.0,
                14.0,
            )),
            true,
        ),
        (
            "different right-hand side",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                15.0,
            )),
            true,
        ),
        (
            "one with 'bool', one without",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                true,
                None,
                12.0,
                14.0,
            )),
            false,
        ),
        (
            "one with vector matching, one without",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                None,
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &[], false, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            false,
        ),
        (
            "different cardinality",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(1, &[], false, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(3, &[], false, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            false,
        ),
        (
            "different matching labels",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &["foo"], false, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &["bar"], false, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            false,
        ),
        (
            "one with 'on', one with 'ignoring'",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &[], true, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &[], false, &[], no_fill.clone())),
                12.0,
                14.0,
            )),
            false,
        ),
        (
            "different included labels",
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &[], false, &["foo"], no_fill.clone())),
                12.0,
                14.0,
            )),
            Box::new(binary_at(
                BINARY_ADD,
                pos_copy(&p12),
                false,
                Some(vm(0, &[], false, &["bar"], no_fill)),
                12.0,
                14.0,
            )),
            false,
        ),
    ]);
}
