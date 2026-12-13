use std::time::Duration;

use mimir_proto::streamingpromqlpb::core::*;
use mimir_proto::streamingpromqlpb::functions::Function;
use mimir_streamingpromql::planning::core::*;
use mimir_streamingpromql::planning::{Node, QueryPlanVersion, RangeParams, SplitNode};
use mimir_streamingpromql::types::QueryTimeRange;

pub fn ts(ms: i64) -> Option<mimir_proto::well_known::GoTimestamp> {
    Some(mimir_proto::well_known::GoTimestamp::from(
        i128::from(ms) * 1_000_000,
    ))
}

pub fn no_timestamp() -> Option<mimir_proto::well_known::GoTimestamp> {
    None
}

pub fn dur(ms: i64) -> mimir_proto::well_known::GoDuration {
    mimir_proto::well_known::GoDuration(ms.saturating_mul(1_000_000))
}

pub fn range(start_ms: i64, end_ms: i64, step_ms: i64) -> QueryTimeRange {
    QueryTimeRange::new_range(start_ms, end_ms, step_ms)
}

pub fn instant(ms: i64) -> QueryTimeRange {
    QueryTimeRange::new_instant(ms)
}

pub fn matcher(match_type: i64, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher {
        r#type: match_type,
        name: name.to_string(),
        value: value.to_string(),
    }
}

pub fn eq_matcher(name: &str, value: &str) -> LabelMatcher {
    matcher(0, name, value)
}

pub fn neq_matcher(name: &str, value: &str) -> LabelMatcher {
    matcher(1, name, value)
}

pub fn re_matcher(name: &str, value: &str) -> LabelMatcher {
    matcher(2, name, value)
}

pub fn nre_matcher(name: &str, value: &str) -> LabelMatcher {
    matcher(3, name, value)
}

pub fn number_literal(value: f64) -> NumberLiteral {
    NumberLiteral {
        node_id: 0,
        details: NumberLiteralDetails {
            value,
            expression_position: PositionRange::default(),
        },
    }
}

pub fn string_literal(value: &str) -> StringLiteral {
    StringLiteral {
        node_id: 0,
        details: StringLiteralDetails {
            value: value.to_string(),
            expression_position: PositionRange::default(),
        },
    }
}

pub fn aggregate(
    op: AggregationOperation,
    grouping: &[&str],
    without: bool,
    inner: Box<dyn Node>,
    param: Option<Box<dyn Node>>,
) -> AggregateExpression {
    AggregateExpression {
        node_id: 0,
        details: AggregateExpressionDetails {
            op: op as i32,
            grouping: grouping.iter().map(|s| (*s).to_string()).collect(),
            without,
            expression_position: PositionRange::default(),
        },
        inner: Some(inner),
        param,
    }
}

pub fn binary(op: BinaryOperation, lhs: Box<dyn Node>, rhs: Box<dyn Node>) -> BinaryExpression {
    BinaryExpression {
        node_id: 0,
        details: BinaryExpressionDetails {
            op: op as i32,
            vector_matching: None,
            return_bool: false,
            expression_position: PositionRange::default(),
            hints: None,
        },
        lhs: Some(lhs),
        rhs: Some(rhs),
    }
}

pub fn function(function: Function, args: Vec<Box<dyn Node>>) -> FunctionCall {
    FunctionCall {
        node_id: 0,
        details: FunctionCallDetails {
            function: function as i32,
            absent_labels: Vec::new(),
            expression_position: PositionRange::default(),
        },
        args,
    }
}

pub fn vector_selector(matchers: Vec<LabelMatcher>) -> VectorSelector {
    VectorSelector {
        node_id: 0,
        details: VectorSelectorDetails {
            matchers,
            timestamp: no_timestamp(),
            offset: Default::default(),
            expression_position: PositionRange::default(),
            return_sample_timestamps: false,
            skip_histogram_buckets: false,
            smoothed: false,
            return_sample_timestamps_preserve_histograms: false,
            subsets: Vec::new(),
        },
    }
}

pub fn matrix_selector(matchers: Vec<LabelMatcher>, range_ms: i64) -> MatrixSelector {
    MatrixSelector {
        node_id: 0,
        details: MatrixSelectorDetails {
            matchers,
            timestamp: no_timestamp(),
            offset: Default::default(),
            range: dur(range_ms),
            expression_position: PositionRange::default(),
            skip_histogram_buckets: false,
            smoothed: false,
            anchored: false,
            counter_aware: false,
            subsets: Vec::new(),
            anchored_resets_changes: false,
        },
    }
}

pub fn subquery(inner: Box<dyn Node>, range_ms: i64, step_ms: i64) -> Subquery {
    Subquery {
        node_id: 0,
        details: SubqueryDetails {
            timestamp: no_timestamp(),
            offset: Default::default(),
            range: dur(range_ms),
            step: dur(step_ms),
            expression_position: PositionRange::default(),
        },
        inner: Some(inner),
    }
}

pub fn unary(op: UnaryOperation, inner: Box<dyn Node>) -> UnaryExpression {
    UnaryExpression {
        node_id: 0,
        details: UnaryExpressionDetails {
            op: op as i32,
            expression_position: PositionRange::default(),
        },
        inner: Some(inner),
    }
}

pub fn assert_equiv(a: &dyn Node, b: &dyn Node, expected: bool) {
    assert_eq!(
        expected,
        a.equivalent_to_ignoring_hints_and_children(b),
        "a equiv b"
    );
    assert_eq!(
        expected,
        b.equivalent_to_ignoring_hints_and_children(a),
        "b equiv a"
    );
    assert!(a.equivalent_to_ignoring_hints_and_children(a), "a equiv a");
    assert!(b.equivalent_to_ignoring_hints_and_children(b), "b equiv b");
}

pub fn merge_err(first: &mut dyn Node, second: &dyn Node) -> String {
    first.merge_hints(second).unwrap_err()
}

pub fn qtr(min_t: i64, max_t: i64) -> mimir_streamingpromql::planning::QueriedTimeRange {
    mimir_streamingpromql::planning::QueriedTimeRange::new(min_t, max_t)
}

pub const NO_DATA: mimir_streamingpromql::planning::QueriedTimeRange =
    mimir_streamingpromql::planning::QueriedTimeRange {
        min_t: 0,
        max_t: 0,
        any_data_queried: false,
    };

pub fn range_params(range_ms: i64, offset_ms: i64, timestamp_ms: Option<i64>) -> RangeParams {
    RangeParams {
        is_set: true,
        range: Duration::from_millis(range_ms.unsigned_abs()),
        offset_ms,
        has_timestamp: timestamp_ms.is_some(),
        timestamp_ms: timestamp_ms.unwrap_or(0),
    }
}

pub fn plan_version(node: &dyn Node, time_range: QueryTimeRange) -> QueryPlanVersion {
    node.minimum_required_plan_version(time_range).unwrap()
}
