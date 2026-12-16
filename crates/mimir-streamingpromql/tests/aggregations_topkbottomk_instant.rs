#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/aggregations/topkbottomk/instant_query_test.go::TestTopKBottomKInstantQuery_GroupingAndSorting

#[allow(dead_code, unused_imports)]
mod aggregations_common;

use aggregations_common::{instant_range, labels, release_metadata, tracker};
use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::operators::aggregations::topkbottomk::topk_bottomk;
use mimir_streamingpromql::operators::scalars::ScalarConstant;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::{FPoint, InstantVectorSeriesData};
use mimir_tsdb::labels::Labels;

fn run_case(
    input: Vec<Labels>,
    grouping: &[&str],
    without: bool,
    expected_groups: Vec<Vec<Labels>>,
) {
    let tracker = tracker();
    let time_range = instant_range(0);
    let mut data = Vec::with_capacity(input.len());
    for (idx, _) in input.iter().enumerate() {
        let mut floats = mimir_streamingpromql::types::pool::get_fpoint_slice(1, &tracker)
            .expect("float points");
        floats.push(FPoint::new(0, idx as f64));
        data.push(InstantVectorSeriesData {
            floats,
            histograms: vec![],
        });
    }
    let inner = TestOperator::new(input.clone(), data, tracker.clone());
    let param = ScalarConstant::new(2.0, time_range, tracker.clone(), PositionRange::default());
    let mut op = topk_bottomk::new(
        Box::new(inner),
        Box::new(param),
        time_range,
        grouping.iter().map(|s| (*s).to_string()).collect(),
        without,
        false,
        tracker.clone(),
        PositionRange::default(),
    );
    let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
    let mut actual = output
        .iter()
        .map(|series| series.labels.clone())
        .collect::<Vec<_>>();
    actual.sort();
    let mut expected = input;
    expected.sort();
    assert_eq!(
        expected, actual,
        "output does not contain same series as input"
    );

    let mut used = vec![false; output.len()];
    for group in expected_groups {
        let first = output
            .iter()
            .position(|series| series.labels == group[0])
            .expect("group first series");
        assert!(!used[first]);
        used[first] = true;
        for (offset, expected) in group.iter().enumerate().skip(1) {
            let idx = first + offset;
            assert!(idx < output.len());
            assert_eq!(*expected, output[idx].labels);
            assert!(!used[idx]);
            used[idx] = true;
        }
    }
    release_metadata(output, &tracker);
    assert!(op.finished_reading().is_ok());
}

#[test]
fn topk_bottomk_instant_query_grouping_and_sorting() {
    run_case(vec![], &[], false, vec![]);
    run_case(
        vec![labels(&[("pod", "1")]), labels(&[("pod", "2")])],
        &[],
        false,
        vec![vec![labels(&[("pod", "1")]), labels(&[("pod", "2")])]],
    );
    run_case(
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
            vec![
                labels(&[("pod", "1"), ("group", "A")]),
                labels(&[("pod", "2"), ("group", "A")]),
            ],
            vec![
                labels(&[("pod", "1"), ("group", "B")]),
                labels(&[("pod", "2"), ("group", "B")]),
            ],
            vec![labels(&[("pod", "2"), ("group", "C")])],
            vec![labels(&[("pod", "1")]), labels(&[("pod", "2")])],
        ],
    );
    run_case(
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
            vec![
                labels(&[("pod", "1"), ("env", "test"), ("group", "A")]),
                labels(&[("pod", "2"), ("env", "test"), ("group", "A")]),
            ],
            vec![
                labels(&[("pod", "1"), ("env", "prod"), ("group", "A")]),
                labels(&[("pod", "2"), ("env", "prod"), ("group", "A")]),
            ],
            vec![
                labels(&[("pod", "1"), ("env", "test"), ("group", "B")]),
                labels(&[("pod", "2"), ("env", "test"), ("group", "B")]),
            ],
            vec![
                labels(&[("pod", "1"), ("env", "prod"), ("group", "B")]),
                labels(&[("pod", "2"), ("env", "prod"), ("group", "B")]),
            ],
            vec![labels(&[("pod", "2"), ("env", "test"), ("group", "C")])],
            vec![labels(&[("pod", "2"), ("env", "prod"), ("group", "C")])],
            vec![labels(&[("pod", "1")]), labels(&[("pod", "2")])],
            vec![
                labels(&[("pod", "1"), ("env", "prod")]),
                labels(&[("pod", "2"), ("env", "prod")]),
            ],
            vec![
                labels(&[("pod", "1"), ("group", "B")]),
                labels(&[("pod", "2"), ("group", "B")]),
            ],
        ],
    );
    run_case(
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
            vec![
                labels(&[("pod", "1"), ("group", "A")]),
                labels(&[("pod", "2"), ("group", "A")]),
            ],
            vec![
                labels(&[("pod", "1"), ("group", "B")]),
                labels(&[("pod", "2"), ("group", "B")]),
            ],
            vec![labels(&[("pod", "2"), ("group", "C")])],
            vec![labels(&[("pod", "1")]), labels(&[("pod", "2")])],
        ],
    );
}
