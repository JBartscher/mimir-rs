#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/aggregations/count_values_test.go::TestCountValues_GroupLabelling

#[allow(dead_code, unused_imports)]
mod aggregations_common;

use aggregations_common::{
    assert_metadata_labels, instant_range, labels, release_metadata, tracker,
};
use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::operators::aggregations::count_values::CountValues;
use mimir_streamingpromql::operators::string::StringLiteral;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::Operator;
use mimir_streamingpromql::types::{
    FPoint, InstantVectorOperator, InstantVectorSeriesData, SeriesOperator,
};
use mimir_tsdb::labels::Labels;

fn metric(name: &str, pairs: &[(&str, &str)]) -> Labels {
    let mut all = vec![("__name__", name)];
    all.extend_from_slice(pairs);
    labels(&all)
}

#[test]
fn count_values_group_labelling() {
    let cases: Vec<(Vec<&str>, bool, Labels, Labels)> = vec![
        (
            vec![],
            false,
            metric("my_metric", &[("env", "prod")]),
            labels(&[("value", "123")]),
        ),
        (
            vec!["env"],
            false,
            metric("my_metric", &[]),
            labels(&[("value", "123")]),
        ),
        (
            vec!["env"],
            false,
            metric("my_metric", &[("foo", "bar")]),
            labels(&[("value", "123")]),
        ),
        (
            vec!["env"],
            false,
            metric("my_metric", &[("env", "prod"), ("foo", "bar")]),
            labels(&[("env", "prod"), ("value", "123")]),
        ),
        (
            vec!["cluster", "env"],
            false,
            metric("my_metric", &[("env", "prod"), ("foo", "bar")]),
            labels(&[("env", "prod"), ("value", "123")]),
        ),
        (
            vec!["cluster", "env"],
            false,
            metric(
                "my_metric",
                &[("env", "prod"), ("cluster", "cluster-1"), ("foo", "bar")],
            ),
            labels(&[("env", "prod"), ("cluster", "cluster-1"), ("value", "123")]),
        ),
        (
            vec!["env", "cluster"],
            false,
            metric(
                "my_metric",
                &[("env", "prod"), ("cluster", "cluster-1"), ("foo", "bar")],
            ),
            labels(&[("env", "prod"), ("cluster", "cluster-1"), ("value", "123")]),
        ),
        (
            vec!["env", "cluster", "z-label"],
            false,
            metric(
                "my_metric",
                &[
                    ("env", "prod"),
                    ("cluster", "cluster-1"),
                    ("foo", "bar"),
                    ("z-label", "z-value"),
                ],
            ),
            labels(&[
                ("env", "prod"),
                ("cluster", "cluster-1"),
                ("value", "123"),
                ("z-label", "z-value"),
            ]),
        ),
        (
            vec!["cluster", "env", "__name__"],
            false,
            metric(
                "my_metric",
                &[("env", "prod"), ("cluster", "cluster-1"), ("foo", "bar")],
            ),
            labels(&[
                ("__name__", "my_metric"),
                ("env", "prod"),
                ("cluster", "cluster-1"),
                ("value", "123"),
            ]),
        ),
        (
            vec!["env"],
            true,
            metric(
                "my_metric",
                &[("a-label", "a-value"), ("f-label", "f-value")],
            ),
            labels(&[
                ("a-label", "a-value"),
                ("f-label", "f-value"),
                ("value", "123"),
            ]),
        ),
        (
            vec!["env"],
            true,
            metric(
                "my_metric",
                &[
                    ("env", "prod"),
                    ("a-label", "a-value"),
                    ("f-label", "f-value"),
                ],
            ),
            labels(&[
                ("a-label", "a-value"),
                ("f-label", "f-value"),
                ("value", "123"),
            ]),
        ),
        (
            vec!["cluster", "env"],
            true,
            metric(
                "my_metric",
                &[
                    ("env", "prod"),
                    ("cluster", "cluster-1"),
                    ("a-label", "a-value"),
                    ("f-label", "f-value"),
                ],
            ),
            labels(&[
                ("a-label", "a-value"),
                ("f-label", "f-value"),
                ("value", "123"),
            ]),
        ),
        (
            vec!["env", "cluster", "z-label"],
            true,
            metric(
                "my_metric",
                &[
                    ("env", "prod"),
                    ("cluster", "cluster-1"),
                    ("a-label", "a-value"),
                    ("f-label", "f-value"),
                    ("z-label", "z-value"),
                ],
            ),
            labels(&[
                ("a-label", "a-value"),
                ("f-label", "f-value"),
                ("value", "123"),
            ]),
        ),
        (
            vec!["cluster", "env", "value"],
            true,
            metric(
                "my_metric",
                &[("env", "prod"), ("cluster", "cluster-1"), ("value", "foo")],
            ),
            labels(&[("value", "123")]),
        ),
        (
            vec!["cluster", "env"],
            false,
            metric(
                "my_metric",
                &[("env", "prod"), ("cluster", "cluster-1"), ("value", "foo")],
            ),
            labels(&[("env", "prod"), ("cluster", "cluster-1"), ("value", "123")]),
        ),
    ];
    for (grouping, without, input, expected) in cases {
        let tracker = tracker();
        let inner = TestOperator::new(
            vec![input],
            vec![{
                let mut floats = mimir_streamingpromql::types::pool::get_fpoint_slice(1, &tracker)
                    .expect("float points");
                floats.push(FPoint::new(0, 123.0));
                InstantVectorSeriesData {
                    floats,
                    histograms: vec![],
                }
            }],
            tracker.clone(),
        );
        let mut op = CountValues::new(
            Box::new(inner),
            Box::new(StringLiteral::new(
                "value".to_string(),
                instant_range(0),
                tracker.clone(),
                PositionRange::default(),
            )),
            instant_range(0),
            grouping.iter().map(|s| (*s).to_string()).collect(),
            without,
            tracker.clone(),
            PositionRange::default(),
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_metadata_labels(&[expected], &output);
        release_metadata(output, &tracker);
        let data = op.next_series().expect("series data");
        assert_eq!(vec![FPoint::new(0, 1.0)], data.floats);
        let mut floats = data.floats;
        let mut histograms = data.histograms;
        mimir_streamingpromql::types::pool::put_fpoint_slice(&mut floats, &tracker);
        mimir_streamingpromql::types::pool::put_hpoint_slice(&mut histograms, &tracker);
        assert!(op.finished_reading().is_ok());
    }
}
