#![allow(clippy::unwrap_used)]
//! Ports of upstream planning/core description tests.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core.

#[allow(dead_code, unused_imports)]
mod planning_test_helpers;

use mimir_proto::compat::LabelAdapter;
use mimir_proto::streamingpromqlpb::core::{
    AggregationOperation, BinaryExpressionHints, BinaryOperation, SubsetMatchers, UnaryOperation,
    VectorMatchFillValues, VectorMatching,
};
use mimir_proto::streamingpromqlpb::functions::Function;
use mimir_streamingpromql::planning::core::{
    AggregateExpression, BinaryExpression, FunctionCall, MatrixSelector, Subquery, VectorSelector,
};
use mimir_streamingpromql::planning::Node;
use planning_test_helpers::*;

// Upstream: pkg/streamingpromql/planning/core/aggregate_expression_test.go::TestAggregateExpression_Describe
#[test]
fn upstream_planning_core_test_aggregate_expression_describe() {
    let cases = [
        (
            AggregationOperation::AGGREGATION_COUNT,
            &[][..],
            false,
            "count",
        ),
        (
            AggregationOperation::AGGREGATION_COUNT,
            &["foo"][..],
            false,
            "count by (foo)",
        ),
        (
            AggregationOperation::AGGREGATION_COUNT,
            &["foo", "bar", "baz"][..],
            false,
            "count by (foo, bar, baz)",
        ),
        (
            AggregationOperation::AGGREGATION_COUNT,
            &[][..],
            true,
            "count without ()",
        ),
        (
            AggregationOperation::AGGREGATION_COUNT,
            &["foo"][..],
            true,
            "count without (foo)",
        ),
        (
            AggregationOperation::AGGREGATION_COUNT,
            &["foo", "bar", "baz"][..],
            true,
            "count without (foo, bar, baz)",
        ),
    ];
    for (op, grouping, without, expected) in cases {
        let node = aggregate(op, grouping, without, Box::new(number_literal(1.0)), None);
        assert_eq!(expected, node.describe());
    }
}

fn binary_with_details(
    op: BinaryOperation,
    return_bool: bool,
    vector_matching: Option<VectorMatching>,
    hints: Option<BinaryExpressionHints>,
) -> BinaryExpression {
    let mut node = binary(
        op,
        Box::new(number_literal(1.0)),
        Box::new(number_literal(2.0)),
    );
    node.details.return_bool = return_bool;
    node.details.vector_matching = vector_matching;
    node.details.hints = hints;
    node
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

// Upstream: pkg/streamingpromql/planning/core/binary_expression_test.go::TestBinaryExpression_Describe
#[test]
fn upstream_planning_core_test_binary_expression_describe() {
    let cases = vec![
        (
            binary_with_details(BinaryOperation::BINARY_ADD, false, None, None),
            "LHS + RHS",
        ),
        (
            binary_with_details(BinaryOperation::BINARY_GTR, true, None, None),
            "LHS > bool RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(0, &[], false, &[])),
                None,
            ),
            "LHS + RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(0, &["foo"], false, &[])),
                None,
            ),
            "LHS + ignoring (foo) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(0, &["foo", "bar", "baz"], false, &[])),
                None,
            ),
            "LHS + ignoring (foo, bar, baz) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(0, &[], true, &[])),
                None,
            ),
            "LHS + on () RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(0, &["foo"], true, &[])),
                None,
            ),
            "LHS + on (foo) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(0, &["foo", "bar", "baz"], true, &[])),
                None,
            ),
            "LHS + on (foo, bar, baz) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(1, &["foo"], false, &[])),
                None,
            ),
            "LHS + ignoring (foo) group_left () RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(1, &["foo"], false, &["bar"])),
                None,
            ),
            "LHS + ignoring (foo) group_left (bar) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(1, &["foo"], false, &["bar", "baz", "quux"])),
                None,
            ),
            "LHS + ignoring (foo) group_left (bar, baz, quux) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(vm(2, &["foo"], false, &[])),
                None,
            ),
            "LHS + ignoring (foo) group_right () RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(VectorMatching {
                    fill_values: VectorMatchFillValues {
                        lhs: 0.0,
                        lhs_set: true,
                        rhs: 0.0,
                        rhs_set: true,
                    },
                    ..vm(0, &["cluster"], true, &[])
                }),
                None,
            ),
            "LHS + on (cluster) fill (0) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(VectorMatching {
                    fill_values: VectorMatchFillValues {
                        lhs: f64::NAN,
                        lhs_set: true,
                        rhs: f64::NAN,
                        rhs_set: true,
                    },
                    ..vm(0, &["cluster"], true, &[])
                }),
                None,
            ),
            "LHS + on (cluster) fill (NaN) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(VectorMatching {
                    fill_values: VectorMatchFillValues {
                        lhs: f64::NAN,
                        lhs_set: true,
                        rhs: 1.0,
                        rhs_set: true,
                    },
                    ..vm(0, &["cluster"], true, &[])
                }),
                None,
            ),
            "LHS + on (cluster) fill_left (NaN) fill_right (1) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(VectorMatching {
                    fill_values: VectorMatchFillValues {
                        lhs: 1.0,
                        lhs_set: true,
                        rhs: 2.0,
                        rhs_set: true,
                    },
                    ..vm(0, &["cluster"], true, &[])
                }),
                None,
            ),
            "LHS + on (cluster) fill_left (1) fill_right (2) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(VectorMatching {
                    fill_values: VectorMatchFillValues {
                        lhs: 0.0,
                        lhs_set: true,
                        ..Default::default()
                    },
                    ..vm(0, &["env"], false, &[])
                }),
                None,
            ),
            "LHS + ignoring (env) fill_left (0) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                Some(VectorMatching {
                    fill_values: VectorMatchFillValues {
                        rhs: 0.0,
                        rhs_set: true,
                        ..Default::default()
                    },
                    ..vm(0, &["cluster"], true, &[])
                }),
                None,
            ),
            "LHS + on (cluster) fill_right (0) RHS",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                None,
                Some(BinaryExpressionHints {
                    include: vec!["region".into(), "env".into()],
                    exclude: Vec::new(),
                }),
            ),
            "LHS + RHS, hints include (region, env)",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                None,
                Some(BinaryExpressionHints::default()),
            ),
            "LHS + RHS, hints exclude ()",
        ),
        (
            binary_with_details(
                BinaryOperation::BINARY_ADD,
                false,
                None,
                Some(BinaryExpressionHints {
                    include: Vec::new(),
                    exclude: vec!["foo".into(), "bar".into()],
                }),
            ),
            "LHS + RHS, hints exclude (foo, bar)",
        ),
    ];
    for (node, expected) in cases {
        assert_eq!(expected, node.describe());
    }
}

// Upstream: pkg/streamingpromql/planning/core/function_call_test.go::TestFunctionCall_Describe
#[test]
fn upstream_planning_core_test_function_call_describe() {
    let abs = function(Function::FUNCTION_ABS, vec![Box::new(number_literal(1.0))]);
    assert_eq!("abs(...)", abs.describe());

    let mut absent = function(
        Function::FUNCTION_ABSENT,
        vec![Box::new(number_literal(1.0))],
    );
    absent.details.absent_labels = vec![
        LabelAdapter {
            name: "__name__".into(),
            value: "foo".into(),
        },
        LabelAdapter {
            name: "env".into(),
            value: "bar".into(),
        },
    ];
    assert_eq!(
        r#"absent(...) with labels foo{env="bar"}"#,
        absent.describe()
    );

    let mut absent_over_time = function(
        Function::FUNCTION_ABSENT_OVER_TIME,
        vec![Box::new(number_literal(1.0))],
    );
    absent_over_time.details.absent_labels = absent.details.absent_labels.clone();
    assert_eq!(
        r#"absent_over_time(...) with labels foo{env="bar"}"#,
        absent_over_time.describe()
    );
}

// Upstream: pkg/streamingpromql/planning/core/vector_selector_test.go::TestVectorSelector_Describe
#[test]
fn upstream_planning_core_test_vector_selector_describe() {
    let single = vec![eq_matcher("__name__", "foo")];
    let many = vec![
        eq_matcher("__name__", "foo"),
        neq_matcher("env", "test"),
        re_matcher("region", "au-.*"),
        nre_matcher("node", "node-1-.*"),
    ];
    let subset = |env: &str| SubsetMatchers {
        filter: vec![eq_matcher("env", env)],
        all_matchers: vec![eq_matcher("__name__", "foo"), eq_matcher("env", env)],
    };

    let mut node = vector_selector(single.clone());
    assert_eq!(r#"{__name__="foo"}"#, node.describe());

    node.details.matchers = many;
    assert_eq!(
        r#"{__name__="foo", env!="test", region=~"au-.*", node!~"node-1-.*"}"#,
        node.describe()
    );

    node.details.matchers = single.clone();
    node.details.offset = dur(3_600_000);
    assert_eq!(r#"{__name__="foo"} offset 1h0m0s"#, node.describe());

    node.details.offset = Default::default();
    node.details.timestamp = ts(123_456);
    assert_eq!(
        r#"{__name__="foo"} @ 123456 (1970-01-01T00:02:03.456Z)"#,
        node.describe()
    );

    node.details.offset = dur(3_600_000);
    assert_eq!(
        r#"{__name__="foo"} @ 123456 (1970-01-01T00:02:03.456Z) offset 1h0m0s"#,
        node.describe()
    );

    let mut node = vector_selector(single.clone());
    node.details.return_sample_timestamps = true;
    assert_eq!(
        r#"{__name__="foo"}, return sample timestamps"#,
        node.describe()
    );

    let mut node = vector_selector(single.clone());
    node.details.skip_histogram_buckets = true;
    assert_eq!(
        r#"{__name__="foo"}, skip histogram buckets"#,
        node.describe()
    );

    node.details.smoothed = true;
    assert_eq!(
        r#"{__name__="foo"} smoothed, skip histogram buckets"#,
        node.describe()
    );

    node.details.skip_histogram_buckets = false;
    assert_eq!(r#"{__name__="foo"} smoothed"#, node.describe());

    let mut node = vector_selector(single.clone());
    node.details.subsets = vec![subset("prod")];
    assert_eq!(
        r#"{__name__="foo"}, subsets: {env="prod"} ({__name__="foo", env="prod"})"#,
        node.describe()
    );
    node.details.subsets = vec![subset("prod"), subset("test")];
    assert_eq!(
        r#"{__name__="foo"}, subsets: {env="prod"} ({__name__="foo", env="prod"}), {env="test"} ({__name__="foo", env="test"})"#,
        node.describe()
    );
}

// Upstream: pkg/streamingpromql/planning/core/matrix_selector_test.go::TestMatrixSelector_Describe
#[test]
fn upstream_planning_core_test_matrix_selector_describe() {
    let single = vec![eq_matcher("__name__", "foo")];
    let many = vec![
        eq_matcher("__name__", "foo"),
        neq_matcher("env", "test"),
        re_matcher("region", "au-.*"),
        nre_matcher("node", "node-1-.*"),
    ];
    let subset = |env: &str| SubsetMatchers {
        filter: vec![eq_matcher("env", env)],
        all_matchers: vec![eq_matcher("__name__", "foo"), eq_matcher("env", env)],
    };

    let mut node = matrix_selector(single.clone(), 60_000);
    assert_eq!(r#"{__name__="foo"}[1m0s]"#, node.describe());

    node.details.matchers = many;
    assert_eq!(
        r#"{__name__="foo", env!="test", region=~"au-.*", node!~"node-1-.*"}[1m0s]"#,
        node.describe()
    );

    node.details.matchers = single.clone();
    node.details.offset = dur(3_600_000);
    assert_eq!(r#"{__name__="foo"}[1m0s] offset 1h0m0s"#, node.describe());

    node.details.offset = Default::default();
    node.details.timestamp = ts(123_456);
    assert_eq!(
        r#"{__name__="foo"}[1m0s] @ 123456 (1970-01-01T00:02:03.456Z)"#,
        node.describe()
    );

    node.details.offset = dur(3_600_000);
    assert_eq!(
        r#"{__name__="foo"}[1m0s] @ 123456 (1970-01-01T00:02:03.456Z) offset 1h0m0s"#,
        node.describe()
    );

    let mut node = matrix_selector(single.clone(), 60_000);
    node.details.skip_histogram_buckets = true;
    assert_eq!(
        r#"{__name__="foo"}[1m0s], skip histogram buckets"#,
        node.describe()
    );

    node.details.anchored = true;
    assert_eq!(
        r#"{__name__="foo"}[1m0s] anchored, skip histogram buckets"#,
        node.describe()
    );

    node.details.skip_histogram_buckets = false;
    assert_eq!(r#"{__name__="foo"}[1m0s] anchored"#, node.describe());

    node.details.anchored = false;
    node.details.smoothed = true;
    assert_eq!(r#"{__name__="foo"}[1m0s] smoothed"#, node.describe());

    node.details.counter_aware = true;
    assert_eq!(
        r#"{__name__="foo"}[1m0s] smoothed counter aware"#,
        node.describe()
    );

    node.details.smoothed = false;
    node.details.anchored = true;
    node.details.counter_aware = true;
    assert_eq!(r#"{__name__="foo"}[1m0s] anchored"#, node.describe());

    let mut node = matrix_selector(single.clone(), 60_000);
    node.details.counter_aware = true;
    assert_eq!(r#"{__name__="foo"}[1m0s]"#, node.describe());

    let mut node = matrix_selector(single, 60_000);
    node.details.subsets = vec![subset("prod")];
    assert_eq!(
        r#"{__name__="foo"}[1m0s], subsets: {env="prod"} ({__name__="foo", env="prod"})"#,
        node.describe()
    );
    node.details.subsets = vec![subset("prod"), subset("test")];
    assert_eq!(
        r#"{__name__="foo"}[1m0s], subsets: {env="prod"} ({__name__="foo", env="prod"}), {env="test"} ({__name__="foo", env="test"})"#,
        node.describe()
    );
}

// Upstream: pkg/streamingpromql/planning/core/subquery_test.go::TestSubquery_Describe
#[test]
fn upstream_planning_core_test_subquery_describe() {
    let inner = Box::new(vector_selector(vec![eq_matcher("__name__", "foo")]));
    let mut node = subquery(inner, 60_000, 20_000);
    assert_eq!("[1m0s:20s]", node.describe());

    node.details.offset = dur(3_600_000);
    assert_eq!("[1m0s:20s] offset 1h0m0s", node.describe());

    node.details.offset = Default::default();
    node.details.timestamp = ts(123_456);
    assert_eq!(
        "[1m0s:20s] @ 123456 (1970-01-01T00:02:03.456Z)",
        node.describe()
    );

    node.details.offset = dur(3_600_000);
    assert_eq!(
        "[1m0s:20s] @ 123456 (1970-01-01T00:02:03.456Z) offset 1h0m0s",
        node.describe()
    );
}

#[test]
fn helper_unary_import_is_used() {
    let node = unary(UnaryOperation::UNARY_SUB, Box::new(number_literal(1.0)));
    assert_eq!("-", node.describe());
    let _: Option<AggregateExpression> = None;
    let _: Option<FunctionCall> = None;
    let _: Option<MatrixSelector> = None;
    let _: Option<Subquery> = None;
    let _: Option<VectorSelector> = None;
}
