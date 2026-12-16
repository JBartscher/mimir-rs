#![allow(clippy::unwrap_used)]
#![allow(clippy::type_complexity)]

// Upstream: pkg/streamingpromql/operators/aggregations/aggregation_test.go::TestAggregator_ReturnsGroupsFinishedFirstEarliest
// Upstream: pkg/streamingpromql/operators/aggregations/aggregation_test.go::TestAggregator_GroupLabelling
// Upstream: pkg/streamingpromql/operators/aggregations/aggregation_test.go::TestAggregations_ReturnIncompleteGroupsOnEarlyClose
// Upstream: pkg/streamingpromql/operators/aggregations/topkbottomk/topk_bottomk_test.go::TestAggregations_ReturnIncompleteGroupsOnEarlyClose
// Upstream: pkg/streamingpromql/operators/aggregations/aggregation_test.go::TestAggregation_RuntimeMatchersAdjusted

#[allow(dead_code, unused_imports)]
mod aggregations_common;

use std::sync::Arc;

use aggregations_common::{
    assert_metadata_labels, instant_range, labels, range, release_metadata, tracker,
};
use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::operators::aggregations::count_values::CountValues;
use mimir_streamingpromql::operators::aggregations::operator::{Aggregation, Aggregator};
use mimir_streamingpromql::operators::scalars::ScalarConstant;
use mimir_streamingpromql::operators::string::StringLiteral;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::{
    FPoint, HPoint, InstantVectorOperator, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata,
    SeriesOperator,
};
use mimir_streamingpromql::types::{Operator, ScalarOperator};
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;

fn expected_labels(labels: &[Labels]) -> Vec<SeriesMetadata> {
    labels
        .iter()
        .map(|labels| SeriesMetadata {
            labels: labels.clone(),
            drop_name: false,
        })
        .collect()
}

#[test]
fn aggregator_returns_groups_finished_first_earliest() {
    let cases: Vec<(Vec<Labels>, Vec<&str>, Vec<Labels>)> = vec![
        (vec![], vec![], vec![]),
        (
            vec![labels(&[("pod", "1")]), labels(&[("pod", "2")])],
            vec![],
            vec![Labels::empty()],
        ),
        (
            vec![
                labels(&[("pod", "1"), ("group", "B")]),
                labels(&[("pod", "2"), ("group", "B")]),
                labels(&[("pod", "1"), ("group", "A")]),
                labels(&[("pod", "2"), ("group", "A")]),
                labels(&[("pod", "1"), ("group", "C")]),
                labels(&[("pod", "2"), ("group", "C")]),
            ],
            vec!["group"],
            vec![
                labels(&[("group", "B")]),
                labels(&[("group", "A")]),
                labels(&[("group", "C")]),
            ],
        ),
        (
            vec![
                labels(&[("pod", "1"), ("group", "A")]),
                labels(&[("pod", "1"), ("group", "B")]),
                labels(&[("pod", "2"), ("group", "B")]),
                labels(&[("pod", "1"), ("group", "C")]),
                labels(&[("pod", "2"), ("group", "A")]),
                labels(&[("pod", "2"), ("group", "C")]),
            ],
            vec!["group"],
            vec![
                labels(&[("group", "B")]),
                labels(&[("group", "A")]),
                labels(&[("group", "C")]),
            ],
        ),
    ];
    for (input, grouping, expected) in cases {
        let tracker = tracker();
        let mut aggregator = Aggregator::new(
            ItemType::Sum,
            grouping.iter().map(|s| (*s).to_string()).collect(),
            false,
            tracker.clone(),
            instant_range(0),
            PositionRange::default(),
        )
        .expect("aggregator");
        let output = aggregator
            .compute_groups(&expected_labels(&input))
            .expect("groups");
        assert_metadata_labels(&expected, &output);
    }
}

// Regression: grouping must stay linear in the number of series. `count by (pod)` over a
// high-cardinality metric has about as many groups as series; the old implementation rescanned
// every series for every group.
#[test]
fn aggregator_computes_many_groups_in_one_pass() {
    let pods = 20_000usize;
    let mut input = Vec::with_capacity(pods * 2);
    for round in ["a", "b"] {
        for pod in 0..pods {
            input.push(SeriesMetadata {
                labels: labels(&[("pod", &format!("pod-{pod}")), ("replica", round)]),
                drop_name: round == "b" && pod == 7,
            });
        }
    }
    let tracker = tracker();
    let mut aggregator = Aggregator::new(
        ItemType::Count,
        vec!["pod".to_string()],
        false,
        tracker.clone(),
        instant_range(0),
        PositionRange::default(),
    )
    .expect("aggregator");
    let start = std::time::Instant::now();
    let output = aggregator.compute_groups(&input).expect("groups");
    let elapsed = start.elapsed();
    assert_eq!(output.len(), pods);
    for (pod, metadata) in output.iter().enumerate() {
        assert_eq!(metadata.labels, labels(&[("pod", &format!("pod-{pod}"))]));
        assert_eq!(metadata.drop_name, pod == 7, "pod {pod}");
    }
    assert!(elapsed < std::time::Duration::from_secs(10), "{elapsed:?}");
}

#[test]
fn aggregator_group_labelling() {
    let metric = |name: &str, pairs: &[(&str, &str)]| {
        let mut all = vec![("__name__", name)];
        all.extend_from_slice(pairs);
        labels(&all)
    };
    let cases: Vec<(Vec<&str>, bool, Labels, Labels)> = vec![
        (
            vec![],
            false,
            metric("my_metric", &[("env", "prod")]),
            Labels::empty(),
        ),
        (
            vec!["env"],
            false,
            metric("my_metric", &[]),
            Labels::empty(),
        ),
        (
            vec!["env"],
            false,
            metric("my_metric", &[("foo", "bar")]),
            Labels::empty(),
        ),
        (
            vec!["env"],
            false,
            metric("my_metric", &[("env", "prod"), ("foo", "bar")]),
            labels(&[("env", "prod")]),
        ),
        (
            vec!["cluster", "env"],
            false,
            metric("my_metric", &[("env", "prod"), ("foo", "bar")]),
            labels(&[("env", "prod")]),
        ),
        (
            vec!["cluster", "env"],
            false,
            metric(
                "my_metric",
                &[("env", "prod"), ("cluster", "cluster-1"), ("foo", "bar")],
            ),
            labels(&[("env", "prod"), ("cluster", "cluster-1")]),
        ),
        (
            vec!["env", "cluster"],
            false,
            metric(
                "my_metric",
                &[("env", "prod"), ("cluster", "cluster-1"), ("foo", "bar")],
            ),
            labels(&[("env", "prod"), ("cluster", "cluster-1")]),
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
            ]),
        ),
        (vec!["env"], true, metric("my_metric", &[]), Labels::empty()),
        (
            vec!["env"],
            true,
            metric(
                "my_metric",
                &[("a-label", "a-value"), ("f-label", "f-value")],
            ),
            labels(&[("a-label", "a-value"), ("f-label", "f-value")]),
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
            labels(&[("a-label", "a-value"), ("f-label", "f-value")]),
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
            labels(&[("a-label", "a-value"), ("f-label", "f-value")]),
        ),
        (
            vec!["cluster", "env", "cluster"],
            true,
            metric(
                "my_metric",
                &[("a-label", "a-value"), ("f-label", "f-value")],
            ),
            labels(&[("a-label", "a-value"), ("f-label", "f-value")]),
        ),
        (
            vec!["cluster", "env", "__aaa__"],
            true,
            metric(
                "my_metric",
                &[
                    ("__aaa__", "foo"),
                    ("a-label", "a-value"),
                    ("f-label", "f-value"),
                ],
            ),
            labels(&[("a-label", "a-value"), ("f-label", "f-value")]),
        ),
    ];
    for (grouping, without, input, expected) in cases {
        let tracker = tracker();
        let aggregator = Aggregator::new(
            ItemType::Sum,
            grouping.iter().map(|s| (*s).to_string()).collect(),
            without,
            tracker.clone(),
            instant_range(0),
            PositionRange::default(),
        )
        .expect("aggregator");
        let labels_func = aggregator.group_labels_func();
        let bytes_func = aggregator.group_labels_bytes_func();
        assert_eq!(expected, labels_func(&input));
        let mut expected_bytes = Vec::new();
        expected.bytes(&mut expected_bytes);
        let actual = bytes_func(&input);
        if grouping.is_empty() && !without {
            assert!(actual.is_empty());
        } else {
            assert_eq!(expected_bytes, actual);
        }
    }
}

fn dummy_data(
    histogram: bool,
    time_range: QueryTimeRange,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    if histogram {
        let mut histograms =
            mimir_streamingpromql::types::pool::get_hpoint_slice(time_range.step_count, tracker)
                .expect("histogram points");
        for step in 0..time_range.step_count {
            histograms.push(HPoint {
                t: time_range.index_time(step as i64),
                h: Some(Arc::new(FloatHistogram {
                    count: step as f64,
                    ..FloatHistogram::default()
                })),
            });
        }
        InstantVectorSeriesData {
            floats: vec![],
            histograms,
        }
    } else {
        let mut floats =
            mimir_streamingpromql::types::pool::get_fpoint_slice(time_range.step_count, tracker)
                .expect("float points");
        for step in 0..time_range.step_count {
            floats.push(FPoint {
                t: time_range.index_time(step as i64),
                f: step as f64,
            });
        }
        InstantVectorSeriesData {
            floats,
            histograms: vec![],
        }
    }
}

fn simple_aggregation(
    op: ItemType,
) -> impl FnOnce(
    Box<dyn InstantVectorOperator>,
    QueryTimeRange,
    Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> Result<Box<dyn InstantVectorOperator>, mimir_streamingpromql::types::Error> {
    move |inner, time_range, tracker| {
        Ok(Box::new(Aggregation::new(
            inner,
            time_range,
            vec!["group".into()],
            false,
            op,
            tracker,
            PositionRange::default(),
        )?))
    }
}

#[test]
fn aggregations_return_incomplete_groups_on_early_close() {
    let input = vec![
        labels(&[("group", "2"), ("idx", "1")]),
        labels(&[("group", "2"), ("idx", "2")]),
        labels(&[("group", "1"), ("idx", "3")]),
        labels(&[("group", "2"), ("idx", "4")]),
        labels(&[("group", "3"), ("idx", "5")]),
    ];
    let expected = vec![
        labels(&[("group", "1")]),
        labels(&[("group", "2")]),
        labels(&[("group", "3")]),
    ];
    let range_time = range(0, 300_000, 60_000);
    let instant_time = instant_range(0);
    enum Kind {
        Op(ItemType),
        CountValues,
    }
    let cases = vec![
        ("avg", Kind::Op(ItemType::Avg), false),
        ("count", Kind::Op(ItemType::Count), false),
        ("group", Kind::Op(ItemType::Group), false),
        ("max", Kind::Op(ItemType::Max), false),
        ("min", Kind::Op(ItemType::Min), false),
        ("quantile", Kind::Op(ItemType::Quantile), false),
        ("stddev", Kind::Op(ItemType::Stddev), false),
        ("stdvar", Kind::Op(ItemType::Stdvar), false),
        ("sum", Kind::Op(ItemType::Sum), false),
        ("count_values", Kind::CountValues, true),
    ];
    for (name, kind, instant) in cases {
        let tracker = tracker();
        let time_range = if instant { instant_time } else { range_time };
        let mut data = vec![
            dummy_data(false, time_range, &tracker),
            dummy_data(true, time_range, &tracker),
            dummy_data(false, time_range, &tracker),
        ];
        data.push(InstantVectorSeriesData::default());
        data.push(InstantVectorSeriesData::default());
        let inner = TestOperator::new(input.clone(), data, tracker.clone());
        let mut op: Box<dyn InstantVectorOperator> = match kind {
            Kind::Op(op) => {
                simple_aggregation(op)(Box::new(inner), time_range, tracker.clone()).expect(name)
            }
            Kind::CountValues => Box::new(CountValues::new(
                Box::new(inner),
                Box::new(StringLiteral::new(
                    "value".to_string(),
                    time_range,
                    tracker.clone(),
                    PositionRange::default(),
                )),
                time_range,
                vec!["group".into()],
                false,
                tracker.clone(),
                PositionRange::default(),
            )),
        };
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        if name == "count_values" {
            let mut actual = output.iter().map(|s| s.labels.clone()).collect::<Vec<_>>();
            actual.sort();
            let mut expected = vec![
                labels(&[("group", "1"), ("value", "0")]),
                labels(&[("group", "2"), ("value", "0")]),
                labels(&[("group", "2"), ("value", "{count:0, sum:0}")]),
            ];
            expected.sort();
            assert_eq!(expected, actual);
        } else {
            assert_metadata_labels(&expected, &output);
        }
        release_metadata(output, &tracker);
        let data = op.next_series().expect("first output series");
        let mut floats = data.floats;
        let mut histograms = data.histograms;
        mimir_streamingpromql::types::pool::put_fpoint_slice(&mut floats, &tracker);
        mimir_streamingpromql::types::pool::put_hpoint_slice(&mut histograms, &tracker);
        assert!(op.finished_reading().is_ok());
        op.close();
    }
}

fn runtime_matcher(name: &str, value: &str) -> mimir_streamingpromql::types::Matcher {
    mimir_streamingpromql::types::Matcher {
        match_type: MatchType::RegexMatch,
        name: name.to_string(),
        value: value.to_string(),
    }
}

#[test]
fn aggregation_runtime_matchers_adjusted() {
    let time_range = range(0, 300_000, 60_000);
    let input = vec![
        labels(&[("group", "2"), ("idx", "1")]),
        labels(&[("group", "2"), ("idx", "2")]),
        labels(&[("group", "1"), ("idx", "3")]),
        labels(&[("group", "2"), ("idx", "4")]),
        labels(&[("group", "3"), ("idx", "5")]),
    ];
    let cases: Vec<(
        Vec<&str>,
        bool,
        Vec<mimir_streamingpromql::types::Matcher>,
        Vec<Labels>,
        Vec<Vec<(i64, f64)>>,
    )> = vec![
        (
            vec!["group"],
            false,
            vec![runtime_matcher("group", "1|2|3")],
            vec![
                labels(&[("group", "1")]),
                labels(&[("group", "2")]),
                labels(&[("group", "3")]),
            ],
            vec![
                vec![
                    (0, 0.0),
                    (60_000, 1.0),
                    (120_000, 2.0),
                    (180_000, 3.0),
                    (240_000, 4.0),
                    (300_000, 5.0),
                ],
                vec![
                    (0, 0.0),
                    (60_000, 3.0),
                    (120_000, 6.0),
                    (180_000, 9.0),
                    (240_000, 12.0),
                    (300_000, 15.0),
                ],
                vec![
                    (0, 0.0),
                    (60_000, 1.0),
                    (120_000, 2.0),
                    (180_000, 3.0),
                    (240_000, 4.0),
                    (300_000, 5.0),
                ],
            ],
        ),
        (
            vec!["group"],
            false,
            vec![runtime_matcher("group", "2")],
            vec![labels(&[("group", "2")])],
            vec![vec![
                (0, 0.0),
                (60_000, 3.0),
                (120_000, 6.0),
                (180_000, 9.0),
                (240_000, 12.0),
                (300_000, 15.0),
            ]],
        ),
        (
            vec!["idx"],
            true,
            vec![runtime_matcher("group", "2")],
            vec![
                labels(&[("group", "1")]),
                labels(&[("group", "2")]),
                labels(&[("group", "3")]),
            ],
            vec![
                vec![
                    (0, 0.0),
                    (60_000, 1.0),
                    (120_000, 2.0),
                    (180_000, 3.0),
                    (240_000, 4.0),
                    (300_000, 5.0),
                ],
                vec![
                    (0, 0.0),
                    (60_000, 3.0),
                    (120_000, 6.0),
                    (180_000, 9.0),
                    (240_000, 12.0),
                    (300_000, 15.0),
                ],
                vec![
                    (0, 0.0),
                    (60_000, 1.0),
                    (120_000, 2.0),
                    (180_000, 3.0),
                    (240_000, 4.0),
                    (300_000, 5.0),
                ],
            ],
        ),
        (
            vec!["group"],
            false,
            vec![runtime_matcher("idx", "1|2")],
            vec![
                labels(&[("group", "1")]),
                labels(&[("group", "2")]),
                labels(&[("group", "3")]),
            ],
            vec![
                vec![
                    (0, 0.0),
                    (60_000, 1.0),
                    (120_000, 2.0),
                    (180_000, 3.0),
                    (240_000, 4.0),
                    (300_000, 5.0),
                ],
                vec![
                    (0, 0.0),
                    (60_000, 3.0),
                    (120_000, 6.0),
                    (180_000, 9.0),
                    (240_000, 12.0),
                    (300_000, 15.0),
                ],
                vec![
                    (0, 0.0),
                    (60_000, 1.0),
                    (120_000, 2.0),
                    (180_000, 3.0),
                    (240_000, 4.0),
                    (300_000, 5.0),
                ],
            ],
        ),
    ];
    for (grouping, without, matchers, expected_labels, expected_data) in cases {
        let tracker = tracker();
        let inner = TestOperator::new(
            input.clone(),
            (0..input.len())
                .map(|_| dummy_data(false, time_range, &tracker))
                .collect(),
            tracker.clone(),
        );
        let mut op = Aggregation::new(
            Box::new(inner),
            time_range,
            grouping.iter().map(|s| (*s).to_string()).collect(),
            without,
            ItemType::Sum,
            tracker.clone(),
            PositionRange::default(),
        )
        .expect("aggregation");
        let output = op
            .series_metadata(&matchers, tracker.clone())
            .expect("metadata");
        assert_metadata_labels(&expected_labels, &output);
        release_metadata(output, &tracker);
        for expected in expected_data {
            let data = op.next_series().expect("output series");
            let actual: Vec<(i64, f64)> =
                data.floats.iter().map(|point| (point.t, point.f)).collect();
            assert_eq!(expected, actual);
            let mut floats = data.floats;
            let mut histograms = data.histograms;
            mimir_streamingpromql::types::pool::put_fpoint_slice(&mut floats, &tracker);
            mimir_streamingpromql::types::pool::put_hpoint_slice(&mut histograms, &tracker);
        }
        assert!(op.finished_reading().is_ok());
    }
}

#[test]
fn scalar_constant_is_used_for_quantile() {
    let time_range = instant_range(0);
    let tracker = tracker();
    let mut scalar = ScalarConstant::new(0.5, time_range, tracker, PositionRange::default());
    let values = scalar.get_values().expect("values");
    assert_eq!(1, values.samples.len());
    assert_eq!(0.5, values.samples[0].f);
}
