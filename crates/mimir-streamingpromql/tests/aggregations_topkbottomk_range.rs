#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/aggregations/topkbottomk/range_query_test.go::TestTopKBottomKRangeQuery_GroupingAndSorting

#[allow(dead_code, unused_imports)]
mod aggregations_common;

use aggregations_common::{assert_metadata_labels, labels, range, release_metadata, tracker};
use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::operators::aggregations::topkbottomk::topk_bottomk;
use mimir_streamingpromql::operators::scalars::ScalarConstant;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_tsdb::labels::Labels;

fn case(input: Vec<Labels>, grouping: &[&str], without: bool, expected: Vec<Labels>) {
    let tracker = tracker();
    let time_range = range(0, 120_000, 60_000);
    let inner = TestOperator::new(input, Vec::new(), tracker.clone());
    let param = ScalarConstant::new(2.0, time_range, tracker.clone(), PositionRange::default());
    let mut op = topk_bottomk::new(
        Box::new(inner),
        Box::new(param),
        time_range,
        grouping.iter().map(|s| (*s).to_string()).collect(),
        without,
        true,
        tracker.clone(),
        PositionRange::default(),
    );
    let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
    assert_metadata_labels(&expected, &output);
    release_metadata(output, &tracker);
    assert!(op.finished_reading().is_ok());
}

#[test]
fn topk_bottomk_range_query_grouping_and_sorting() {
    case(vec![], &[], false, vec![]);
    case(
        vec![labels(&[("pod", "1")]), labels(&[("pod", "2")])],
        &[],
        false,
        vec![labels(&[("pod", "1")]), labels(&[("pod", "2")])],
    );
    case(
        vec![
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "A")]),
            labels(&[("pod", "1"), ("group", "C")]),
            labels(&[("pod", "2"), ("group", "C")]),
        ],
        &["group"],
        false,
        vec![
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "A")]),
            labels(&[("pod", "1"), ("group", "C")]),
            labels(&[("pod", "2"), ("group", "C")]),
        ],
    );
    case(
        vec![
            labels(&[("pod", "1"), ("group", "A")]),
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1"), ("group", "C")]),
            labels(&[("pod", "2"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "C")]),
        ],
        &["group"],
        false,
        vec![
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "A")]),
            labels(&[("pod", "1"), ("group", "C")]),
            labels(&[("pod", "2"), ("group", "C")]),
        ],
    );
    case(
        vec![
            labels(&[("pod", "1"), ("group", "A")]),
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1")]),
            labels(&[("pod", "2"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "C")]),
            labels(&[("pod", "2")]),
        ],
        &["group"],
        false,
        vec![
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "C")]),
            labels(&[("pod", "1")]),
            labels(&[("pod", "2")]),
        ],
    );
    case(
        vec![
            labels(&[("pod", "1"), ("env", "prod"), ("group", "A")]),
            labels(&[("pod", "1"), ("env", "prod"), ("group", "B")]),
            labels(&[("pod", "2"), ("env", "test"), ("group", "C")]),
            labels(&[("pod", "2"), ("env", "prod"), ("group", "B")]),
            labels(&[("pod", "1")]),
            labels(&[("pod", "2")]),
            labels(&[("pod", "1"), ("env", "test"), ("group", "A")]),
            labels(&[("pod", "1"), ("env", "prod")]),
            labels(&[("pod", "2"), ("env", "test"), ("group", "A")]),
            labels(&[("pod", "2"), ("env", "prod"), ("group", "A")]),
            labels(&[("pod", "1"), ("env", "test"), ("group", "B")]),
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("env", "prod")]),
            labels(&[("pod", "2"), ("env", "prod"), ("group", "C")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "2"), ("env", "test"), ("group", "B")]),
        ],
        &["env", "group"],
        false,
        vec![
            labels(&[("pod", "2"), ("env", "test"), ("group", "C")]),
            labels(&[("pod", "1"), ("env", "prod"), ("group", "B")]),
            labels(&[("pod", "2"), ("env", "prod"), ("group", "B")]),
            labels(&[("pod", "1")]),
            labels(&[("pod", "2")]),
            labels(&[("pod", "1"), ("env", "test"), ("group", "A")]),
            labels(&[("pod", "2"), ("env", "test"), ("group", "A")]),
            labels(&[("pod", "1"), ("env", "prod"), ("group", "A")]),
            labels(&[("pod", "2"), ("env", "prod"), ("group", "A")]),
            labels(&[("pod", "1"), ("env", "prod")]),
            labels(&[("pod", "2"), ("env", "prod")]),
            labels(&[("pod", "2"), ("env", "prod"), ("group", "C")]),
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1"), ("env", "test"), ("group", "B")]),
            labels(&[("pod", "2"), ("env", "test"), ("group", "B")]),
        ],
    );
    case(
        vec![
            labels(&[("pod", "1"), ("group", "A")]),
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1")]),
            labels(&[("pod", "2"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "C")]),
            labels(&[("pod", "2")]),
        ],
        &["pod"],
        true,
        vec![
            labels(&[("pod", "1"), ("group", "B")]),
            labels(&[("pod", "2"), ("group", "B")]),
            labels(&[("pod", "1"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "A")]),
            labels(&[("pod", "2"), ("group", "C")]),
            labels(&[("pod", "1")]),
            labels(&[("pod", "2")]),
        ],
    );
}
