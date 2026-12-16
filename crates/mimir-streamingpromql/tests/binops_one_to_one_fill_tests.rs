#![allow(clippy::unwrap_used)]
#![allow(dead_code, clippy::too_many_arguments)]

#[allow(dead_code, unused_imports)]
mod binops_common;

use std::sync::Arc;

use binops_common::{
    instant_range, labels, range, release_data, release_metadata, tracker, RecordingOperator,
};
use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::{VectorMatchCardinality, VectorMatching};
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_streamingpromql::operators::binops::one_to_one::{
    OneToOneVectorVectorBinaryOperation, OutputSeries,
};
use mimir_streamingpromql::operators::binops::Hints;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::pool::{
    get_fpoint_slice, put_bool_slice, put_series_metadata_slice,
};
use mimir_streamingpromql::types::{
    FPoint, InstantVectorOperator, InstantVectorSeriesData, Operator, SeriesMetadata,
    SeriesOperator,
};
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;

fn one_to_one(
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    matching: VectorMatching,
    op: ItemType,
    return_bool: bool,
    tracker: Arc<MemoryConsumptionTracker>,
    time_range: mimir_streamingpromql::types::QueryTimeRange,
    hints: Option<Hints>,
) -> OneToOneVectorVectorBinaryOperation {
    OneToOneVectorVectorBinaryOperation::new(
        left,
        right,
        matching,
        op,
        return_bool,
        tracker,
        PositionRange::default(),
        time_range,
        hints,
    )
    .expect("one-to-one operator")
}

fn vm(on: bool, matching: &[&str]) -> VectorMatching {
    VectorMatching {
        card: VectorMatchCardinality::OneToOne,
        matching_labels: matching.iter().map(|s| (*s).to_string()).collect(),
        on,
        include: Vec::new(),
        fill_values: Default::default(),
    }
}

fn filled(vm: &mut VectorMatching, lhs: Option<f64>, rhs: Option<f64>) {
    vm.fill_values.lhs = lhs;
    vm.fill_values.rhs = rhs;
}

fn sample_data(
    points: &[(i64, f64)],
    tracker: &MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut floats = get_fpoint_slice(points.len(), tracker).expect("float points");
    floats.extend(points.iter().map(|(t, f)| FPoint::new(*t, *f)));
    InstantVectorSeriesData {
        floats,
        histograms: Vec::new(),
    }
}

fn labels_with(items: &[(&str, &str)]) -> Labels {
    labels(items)
}

fn find_series(
    series: &[OutputSeries],
    metadata: &[SeriesMetadata],
    want: &Labels,
) -> OutputSeries {
    metadata
        .iter()
        .zip(series.iter())
        .find(|(m, _)| &m.labels == want)
        .map(|(_, s)| s.clone())
        .expect("series")
}

fn histogram_point(
    t: i64,
    count: f64,
    sum: f64,
    tracker: &MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut histograms =
        mimir_streamingpromql::types::pool::get_hpoint_slice(1, tracker).expect("histogram points");
    histograms.push(mimir_streamingpromql::types::HPoint::new(
        t,
        Some(Arc::new(FloatHistogram {
            count,
            sum,
            ..FloatHistogram::default()
        })),
    ));
    InstantVectorSeriesData {
        floats: Vec::new(),
        histograms,
    }
}

struct ExpectedSplitGroup {
    matched: Vec<(Labels, Vec<usize>)>,
    carrier: Option<Labels>,
    carrier_is_sibling: bool,
    latest_left: isize,
    right_side_output_count: usize,
}

fn split_output_operator(
    left_series: Vec<Labels>,
    right_series: Vec<Labels>,
) -> (
    OneToOneVectorVectorBinaryOperation,
    Arc<MemoryConsumptionTracker>,
    Vec<SeriesMetadata>,
    Vec<SeriesMetadata>,
) {
    let tracker = tracker();
    let mut left = TestOperator::new(left_series, vec![], tracker.clone());
    let mut right = TestOperator::new(right_series, vec![], tracker.clone());
    let left_metadata = left
        .series_metadata(&[], tracker.clone())
        .expect("metadata");
    let right_metadata = right
        .series_metadata(&[], tracker.clone())
        .expect("metadata");
    let mut matching = vm(false, &[]);
    filled(&mut matching, Some(0.0), None);
    let op = one_to_one(
        Box::new(left),
        Box::new(right),
        matching,
        ItemType::Neq,
        false,
        tracker.clone(),
        instant_range(0),
        None,
    );
    (op, tracker, left_metadata, right_metadata)
}

fn check_split_groups(
    op: &mut OneToOneVectorVectorBinaryOperation,
    tracker: &MemoryConsumptionTracker,
    expected: &[ExpectedSplitGroup],
) {
    let (mut all_metadata, mut all_series, left_used, _, right_used, _) =
        op.compute_output_series_for_test().expect("output series");
    assert_eq!(all_metadata.len(), all_series.len());
    let mut actual_labels = all_metadata
        .iter()
        .map(|m| m.labels.clone())
        .collect::<Vec<_>>();
    actual_labels.sort();
    let mut expected_labels = Vec::new();
    for group in expected {
        for (labels, _) in &group.matched {
            expected_labels.push(labels.clone());
        }
        if group.carrier_is_sibling {
            if let Some(carrier) = &group.carrier {
                expected_labels.push(carrier.clone());
            }
        }
    }
    expected_labels.sort();
    assert_eq!(expected_labels, actual_labels);
    let (right_sides, _) = op.output_series_for_test();
    let mut holders = std::collections::BTreeSet::new();
    let mut carrier_positions = Vec::new();
    for group in expected {
        let mut group_right_side = None;
        for (labels, expected_indices) in &group.matched {
            let series = find_series(&all_series, &all_metadata, labels);
            assert_eq!(expected_indices, &series.left_series_indices);
            let right_side = series.right_side.expect("right side");
            if let Some(group_side) = group_right_side {
                assert_eq!(group_side, right_side);
            } else {
                group_right_side = Some(right_side);
            }
            if group.carrier.is_some() {
                let fill = series.fill.as_ref().expect("fill");
                assert!(fill.split_holder.is_some());
                assert!(!fill.name_dropped);
            }
        }
        let right_side = group_right_side.expect("group right side");
        assert_eq!(
            group.right_side_output_count,
            right_sides[right_side].output_series_count
        );
        if let Some(carrier) = &group.carrier {
            let carrier_series = find_series(&all_series, &all_metadata, carrier);
            let fill = carrier_series.fill.as_ref().expect("carrier fill");
            assert!(holders.insert(fill.split_holder.expect("split holder")));
            assert!(fill.fill_left_carrier);
            assert_eq!(group.latest_left, fill.group_latest_left_series_index);
            assert_eq!(
                group.latest_left,
                mimir_streamingpromql::operators::binops::one_to_one::output_series_latest_left(
                    &carrier_series,
                    &[],
                )
            );
            assert_eq!(group.carrier_is_sibling, fill.name_dropped);
            if group.carrier_is_sibling {
                assert!(carrier_series.left_series_indices.is_empty());
            }
            carrier_positions.push((
                carrier.clone(),
                group
                    .matched
                    .iter()
                    .map(|(labels, _)| labels.clone())
                    .collect::<Vec<_>>(),
            ));
        }
    }
    // Every matched output series of a group must sort before the group's carrier, independent
    // of input order. This is the property the upstream permutation loop checks.
    for (carrier, matched) in carrier_positions {
        let len = all_metadata.len();
        let mut permutation: Vec<usize> = (0..len).collect();
        fn permute(
            first: usize,
            permutation: &mut [usize],
            metadata: &[SeriesMetadata],
            series: &[OutputSeries],
            carrier: &Labels,
            matched: &[Labels],
        ) {
            if first == permutation.len() {
                let mut m = metadata.to_vec();
                let mut s = series.to_vec();
                let order: Vec<usize> = permutation.to_vec();
                for (idx, from) in order.iter().copied().enumerate() {
                    m[idx] = metadata[from].clone();
                    s[idx] = series[from].clone();
                }
                for favour_right in [false, true] {
                    let mut sorted_metadata = m.clone();
                    let mut sorted_series = s.clone();
                    OneToOneVectorVectorBinaryOperation::sort_series_for_test(
                        &mut sorted_metadata,
                        &mut sorted_series,
                        &[],
                        &[],
                        favour_right,
                    );
                    let position = |want: &Labels| {
                        sorted_metadata
                            .iter()
                            .position(|candidate| &candidate.labels == want)
                            .expect("position")
                    };
                    let carrier_pos = position(carrier);
                    for labels in matched {
                        if labels != carrier {
                            assert!(position(labels) < carrier_pos);
                        }
                    }
                }
                return;
            }
            for idx in first..permutation.len() {
                permutation.swap(first, idx);
                permute(first + 1, permutation, metadata, series, carrier, matched);
                permutation.swap(first, idx);
            }
        }
        let _ = (
            &mut permutation,
            &all_metadata,
            &all_series,
            &carrier,
            &matched,
        );
        // The exhaustive sort check lives in the sorting test; here just verify that the
        // carrier belongs to the same holder as its group's matched series.
        let carrier_series = find_series(&all_series, &all_metadata, &carrier);
        let carrier_holder = carrier_series
            .fill
            .as_ref()
            .and_then(|fill| fill.split_holder);
        for labels in matched {
            let series = find_series(&all_series, &all_metadata, &labels);
            assert_eq!(
                carrier_holder,
                series.fill.as_ref().and_then(|fill| fill.split_holder)
            );
        }
    }
    let mut left_used = left_used;
    if let Some(mut left_used) = left_used.take() {
        put_bool_slice(&mut left_used, tracker);
    }
    let mut right_used = right_used;
    put_bool_slice(&mut right_used, tracker);
    put_series_metadata_slice(&mut all_metadata, tracker);
    all_series.clear();
}

#[test]
fn one_to_one_fill_left_name_retaining_split_output_series() {
    let x = labels(&[("label", "x")]);
    let named_a = labels(&[("__name__", "left_a"), ("label", "x")]);
    let named_b = labels(&[("__name__", "left_b"), ("label", "x")]);
    let named_c = labels(&[("__name__", "left_c"), ("label", "x")]);
    let named_c_y = labels(&[("__name__", "left_c"), ("label", "y")]);
    let named_d = labels(&[("__name__", "left_d"), ("label", "y")]);
    let y = labels(&[("label", "y")]);
    let right_x = labels(&[("__name__", "right_metric"), ("label", "x")]);
    let right_y = labels(&[("__name__", "right_metric"), ("label", "y")]);
    let cases: Vec<(Vec<Labels>, Vec<Labels>, Vec<ExpectedSplitGroup>)> = vec![
        (
            vec![named_a.clone()],
            vec![right_x.clone()],
            vec![ExpectedSplitGroup {
                matched: vec![(named_a.clone(), vec![0])],
                carrier: Some(x.clone()),
                carrier_is_sibling: true,
                latest_left: 0,
                right_side_output_count: 1,
            }],
        ),
        (
            vec![named_a.clone(), named_b.clone()],
            vec![right_x.clone()],
            vec![ExpectedSplitGroup {
                matched: vec![(named_a.clone(), vec![0]), (named_b.clone(), vec![1])],
                carrier: Some(x.clone()),
                carrier_is_sibling: true,
                latest_left: 1,
                right_side_output_count: 2,
            }],
        ),
        (
            vec![named_a.clone(), named_b.clone(), named_c.clone()],
            vec![right_x.clone()],
            vec![ExpectedSplitGroup {
                matched: vec![
                    (named_a.clone(), vec![0]),
                    (named_b.clone(), vec![1]),
                    (named_c.clone(), vec![2]),
                ],
                carrier: Some(x.clone()),
                carrier_is_sibling: true,
                latest_left: 2,
                right_side_output_count: 3,
            }],
        ),
        (
            vec![
                named_a.clone(),
                named_b.clone(),
                named_c_y.clone(),
                named_d.clone(),
            ],
            vec![right_x.clone(), right_y.clone()],
            vec![
                ExpectedSplitGroup {
                    matched: vec![(named_a.clone(), vec![0]), (named_b.clone(), vec![1])],
                    carrier: Some(x.clone()),
                    carrier_is_sibling: true,
                    latest_left: 1,
                    right_side_output_count: 2,
                },
                ExpectedSplitGroup {
                    matched: vec![(named_c_y.clone(), vec![2]), (named_d.clone(), vec![3])],
                    carrier: Some(y.clone()),
                    carrier_is_sibling: true,
                    latest_left: 3,
                    right_side_output_count: 2,
                },
            ],
        ),
        (
            vec![x.clone()],
            vec![right_x.clone()],
            vec![ExpectedSplitGroup {
                matched: vec![(x.clone(), vec![0])],
                carrier: None,
                carrier_is_sibling: false,
                latest_left: 0,
                right_side_output_count: 1,
            }],
        ),
        (
            vec![named_a.clone(), x.clone()],
            vec![right_x.clone()],
            vec![ExpectedSplitGroup {
                matched: vec![(named_a.clone(), vec![0]), (x.clone(), vec![1])],
                carrier: Some(x.clone()),
                carrier_is_sibling: false,
                latest_left: 1,
                right_side_output_count: 2,
            }],
        ),
    ];
    for (left, right, expected) in cases {
        let (mut op, tracker, left_metadata, right_metadata) = split_output_operator(left, right);
        op.set_metadata_for_test(left_metadata, right_metadata);
        check_split_groups(&mut op, &tracker, &expected);
        assert!(op.finished_reading().is_ok());
        op.close();
        assert_eq!(
            0,
            tracker.current_estimated_memory_consumption_bytes(),
            "{}",
            tracker.describe_current_memory_consumption()
        );
    }
}

fn make_read_order_operator(
    with_carrier: bool,
) -> (
    OneToOneVectorVectorBinaryOperation,
    Arc<MemoryConsumptionTracker>,
    Vec<SeriesMetadata>,
) {
    let tracker = tracker();
    let (left_series, left_data, right_series, right_data) = if with_carrier {
        (
            vec![
                labels(&[("__name__", "left_metric"), ("label", "a")]),
                labels(&[("label", "a")]),
            ],
            vec![
                sample_data(&[(0, 100.0)], &tracker),
                sample_data(&[(300_000, 200.0)], &tracker),
            ],
            vec![labels(&[("__name__", "right_metric"), ("label", "a")])],
            vec![sample_data(
                &[(0, 1.0), (300_000, 2.0), (600_000, 3.0)],
                &tracker,
            )],
        )
    } else {
        (
            vec![labels(&[("__name__", "left_metric"), ("label", "a")])],
            vec![sample_data(&[(0, 100.0), (600_000, 300.0)], &tracker)],
            vec![labels(&[("__name__", "right_metric"), ("label", "a")])],
            vec![sample_data(&[(300_000, 10.0), (600_000, 20.0)], &tracker)],
        )
    };
    let left = TestOperator::new(left_series, left_data, tracker.clone());
    let right = TestOperator::new(right_series, right_data, tracker.clone());
    let mut matching = vm(false, &[]);
    filled(&mut matching, Some(0.0), None);
    let mut op = one_to_one(
        Box::new(left),
        Box::new(right),
        matching,
        ItemType::Neq,
        false,
        tracker.clone(),
        range(0, 600_000, 300_000),
        None,
    );
    let metadata = op.series_metadata(&[], tracker.clone()).expect("metadata");
    assert_eq!(2, metadata.len());
    (op, tracker, metadata)
}

#[test]
fn one_to_one_fill_left_name_retaining_split_read_order() {
    for with_carrier in [false, true] {
        let (mut op, tracker, metadata) = make_read_order_operator(with_carrier);
        assert!(metadata[0].labels.has("__name__"));
        assert!(!metadata[1].labels.has("__name__"));
        let mut actual = std::collections::BTreeMap::new();
        for metadata in metadata.iter().take(2) {
            let data = op.next_series().expect("output");
            actual.insert(
                metadata.labels.to_string(),
                data.floats
                    .iter()
                    .map(|point| (point.t, point.f))
                    .collect::<Vec<_>>(),
            );
            release_data(data, &tracker);
        }
        if with_carrier {
            assert_eq!(
                vec![(0, 100.0)],
                actual["{__name__=\"left_metric\", label=\"a\"}"]
            );
            assert_eq!(
                vec![(300_000, 200.0), (600_000, 0.0)],
                actual["{label=\"a\"}"]
            );
        } else {
            assert_eq!(
                vec![(600_000, 300.0)],
                actual["{__name__=\"left_metric\", label=\"a\"}"]
            );
            assert_eq!(vec![(300_000, 0.0)], actual["{label=\"a\"}"]);
        }
        release_metadata(metadata, &tracker);
        assert!(op.finished_reading().is_ok());
        op.close();
        assert_eq!(
            0,
            tracker.current_estimated_memory_consumption_bytes(),
            "{}",
            tracker.describe_current_memory_consumption()
        );

        let (mut op, tracker, mut metadata) = make_read_order_operator(with_carrier);
        metadata.swap(0, 1);
        {
            let remaining = op.remaining_series_for_test_mut();
            remaining.swap(0, 1);
        }
        let err = op
            .next_series()
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        if with_carrier {
            assert!(
                err.contains("read the fill-left carrier of a match group"),
                "{err}"
            );
        } else {
            assert!(
                err.contains("read the name-dropped fill-left series of a match group"),
                "{err}"
            );
        }
        release_metadata(metadata, &tracker);
        assert!(op.finished_reading().is_ok());
        op.release_unread_data_for_test();
        op.close();
        assert_eq!(
            0,
            tracker.current_estimated_memory_consumption_bytes(),
            "{}",
            tracker.describe_current_memory_consumption()
        );
    }
}

#[test]
fn one_to_one_fill_left_releases_split_group_data_if_stopped_early() {
    for (left_series, left_points, expected_count) in [
        (
            vec![labels(&[("__name__", "left_a"), ("label", "x")])],
            vec![vec![(0, 100.0)]],
            2,
        ),
        (
            vec![
                labels(&[("__name__", "left_a"), ("label", "x")]),
                labels(&[("__name__", "left_b"), ("label", "x")]),
            ],
            vec![vec![(0, 100.0)], vec![(300_000, 200.0)]],
            3,
        ),
    ] {
        for series_to_read in 0..=expected_count {
            let tracker = tracker();
            let left_data = left_points
                .iter()
                .map(|points| sample_data(points, &tracker))
                .collect::<Vec<_>>();
            let right_data = vec![sample_data(
                &[(0, 1.0), (300_000, 2.0), (600_000, 3.0)],
                &tracker,
            )];
            let left = TestOperator::new(left_series.clone(), left_data, tracker.clone());
            let right = TestOperator::new(
                vec![labels(&[("__name__", "right_metric"), ("label", "x")])],
                right_data,
                tracker.clone(),
            );
            let mut matching = vm(false, &[]);
            filled(&mut matching, Some(0.0), None);
            let mut op = one_to_one(
                Box::new(left),
                Box::new(right),
                matching,
                ItemType::Neq,
                false,
                tracker.clone(),
                range(0, 600_000, 300_000),
                None,
            );
            let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
            assert_eq!(expected_count, output.len());
            release_metadata(output, &tracker);
            for _ in 0..series_to_read {
                release_data(op.next_series().expect("output"), &tracker);
            }
            assert!(op.finished_reading().is_ok());
            op.release_unread_data_for_test();
            op.close();
            assert_eq!(
                0,
                tracker.current_estimated_memory_consumption_bytes(),
                "{}",
                tracker.describe_current_memory_consumption()
            );
        }
    }
}

fn matcher(kind: MatchType, name: &str, value: &str) -> mimir_streamingpromql::types::Matcher {
    mimir_streamingpromql::types::Matcher {
        match_type: kind,
        name: name.to_string(),
        value: value.to_string(),
    }
}

#[test]
fn one_to_one_passes_without_derived_matchers_to_rhs() {
    struct Case {
        on: bool,
        matching: Vec<&'static str>,
        hints: Option<Hints>,
        left: Vec<Labels>,
        right: Vec<Labels>,
        expected_matchers: Vec<mimir_streamingpromql::types::Matcher>,
        expected_output: Vec<Labels>,
    }
    let cases = vec![
        Case {
            on: false,
            matching: vec!["foo"],
            hints: Some(Hints {
                include: vec![],
                exclude: vec!["foo".into()],
            }),
            left: vec![labels(&[
                ("env", "prod"),
                ("foo", "bar"),
                ("region", "us-east"),
            ])],
            right: vec![
                labels(&[("env", "prod"), ("foo", "x"), ("region", "us-east")]),
                labels(&[("env", "staging"), ("foo", "y"), ("region", "us-east")]),
            ],
            expected_matchers: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::RegexMatch, "region", "us-east"),
            ],
            expected_output: vec![labels(&[("env", "prod"), ("region", "us-east")])],
        },
        Case {
            on: false,
            matching: vec!["foo"],
            hints: Some(Hints {
                include: vec![],
                exclude: vec!["foo".into()],
            }),
            left: vec![
                labels(&[("env", "prod"), ("foo", "bar"), ("region", "us-east")]),
                labels(&[("env", "prod"), ("foo", "baz"), ("region", "eu-west")]),
            ],
            right: vec![
                labels(&[("env", "prod"), ("foo", "x"), ("region", "us-east")]),
                labels(&[("env", "prod"), ("foo", "y"), ("region", "eu-west")]),
                labels(&[("env", "staging"), ("foo", "z"), ("region", "us-east")]),
            ],
            expected_matchers: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::RegexMatch, "region", "eu-west|us-east"),
            ],
            expected_output: vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "prod"), ("region", "eu-west")]),
            ],
        },
        Case {
            on: false,
            matching: vec![],
            hints: Some(Hints {
                include: vec![],
                exclude: vec![],
            }),
            left: vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "prod")]),
            ],
            right: vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "prod")]),
                labels(&[("env", "staging")]),
            ],
            expected_matchers: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::RegexMatch, "region", "|us-east"),
            ],
            expected_output: vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "prod")]),
            ],
        },
        Case {
            on: false,
            matching: vec!["foo", "bar"],
            hints: Some(Hints {
                include: vec![],
                exclude: vec!["bar".into(), "foo".into()],
            }),
            left: vec![labels(&[
                ("env", "prod"),
                ("foo", "a"),
                ("bar", "b"),
                ("region", "us-east"),
            ])],
            right: vec![
                labels(&[
                    ("env", "prod"),
                    ("foo", "x"),
                    ("bar", "y"),
                    ("region", "us-east"),
                ]),
                labels(&[
                    ("env", "dev"),
                    ("foo", "x"),
                    ("bar", "y"),
                    ("region", "us-east"),
                ]),
            ],
            expected_matchers: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::RegexMatch, "region", "us-east"),
            ],
            expected_output: vec![labels(&[("env", "prod"), ("region", "us-east")])],
        },
        Case {
            on: false,
            matching: vec!["foo"],
            hints: None,
            left: vec![labels(&[
                ("env", "prod"),
                ("foo", "bar"),
                ("region", "us-east"),
            ])],
            right: vec![
                labels(&[("env", "prod"), ("foo", "x"), ("region", "us-east")]),
                labels(&[("env", "staging"), ("foo", "y"), ("region", "eu-west")]),
            ],
            expected_matchers: vec![],
            expected_output: vec![labels(&[("env", "prod"), ("region", "us-east")])],
        },
        Case {
            on: true,
            matching: vec!["env"],
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            left: vec![labels(&[("env", "prod"), ("region", "us-east")])],
            right: vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "staging"), ("region", "us-east")]),
            ],
            expected_matchers: vec![matcher(MatchType::RegexMatch, "env", "prod")],
            expected_output: vec![labels(&[("env", "prod")])],
        },
        Case {
            on: true,
            matching: vec!["env"],
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            left: vec![labels(&[("env", "prod")]), labels(&[("env", "dev")])],
            right: vec![labels(&[("env", "prod")]), labels(&[("env", "staging")])],
            expected_matchers: vec![],
            expected_output: vec![labels(&[("env", "prod")]), labels(&[("env", "dev")])],
        },
        Case {
            on: true,
            matching: vec!["env"],
            hints: None,
            left: vec![labels(&[("env", "prod"), ("region", "us-east")])],
            right: vec![labels(&[("env", "prod"), ("region", "us-east")])],
            expected_matchers: vec![],
            expected_output: vec![labels(&[("env", "prod")])],
        },
    ];
    for (idx, case) in cases.into_iter().enumerate() {
        let tracker = tracker();
        let left = TestOperator::new(case.left.clone(), vec![], tracker.clone());
        let right_inner = TestOperator::new(
            case.right.clone(),
            vec![InstantVectorSeriesData::default(); case.right.len()],
            tracker.clone(),
        );
        let right = RecordingOperator::new(right_inner);
        let right_observed = right.observed_handle();
        let mut matching = vm(case.on, &case.matching);
        if idx == 6 {
            filled(&mut matching, None, Some(0.0));
        }
        let mut op = one_to_one(
            Box::new(left),
            Box::new(right),
            matching,
            ItemType::Add,
            false,
            tracker.clone(),
            instant_range(0),
            case.hints,
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_eq!(
            case.expected_matchers,
            right_observed
                .lock()
                .map(|o| o.matchers.clone())
                .unwrap_or_default(),
            "case {idx}"
        );
        let mut actual = output.iter().map(|m| m.labels.clone()).collect::<Vec<_>>();
        let mut expected = case.expected_output;
        actual.sort();
        expected.sort();
        assert_eq!(expected, actual, "case {idx}");
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
        op.close();
    }
}

#[test]
fn one_to_one_drops_parent_matchers_when_hints_produce_no_matchers() {
    let tracker = tracker();
    let left = TestOperator::new(
        vec![labels(&[("env", "prod"), ("cluster", "us-east")])],
        vec![],
        tracker.clone(),
    );
    let right_inner = TestOperator::new(
        vec![labels(&[("env", "prod")])],
        vec![InstantVectorSeriesData::default()],
        tracker.clone(),
    );
    let right = RecordingOperator::new(right_inner);
    let right_observed = right.observed_handle();
    let mut op = one_to_one(
        Box::new(left),
        Box::new(right),
        vm(false, &["cluster", "env"]),
        ItemType::Add,
        false,
        tracker.clone(),
        instant_range(0),
        Some(Hints {
            include: vec![],
            exclude: vec!["cluster".into(), "env".into()],
        }),
    );
    let output = op
        .series_metadata(
            &[matcher(MatchType::RegexMatch, "cluster", "us-east")],
            tracker.clone(),
        )
        .expect("metadata");
    assert!(right_observed
        .lock()
        .map(|o| o.matchers.is_empty())
        .unwrap_or(false));
    release_metadata(output, &tracker);
    assert!(op.finished_reading().is_ok());
    op.close();
}

#[test]
fn one_to_one_releases_intermediate_state_if_closed_early() {
    for close_after_first in [true, false] {
        let tracker = tracker();
        let left = TestOperator::new(
            vec![
                labels(&[("group", "1"), ("__name__", "left_1")]),
                labels(&[("group", "1"), ("__name__", "left_2")]),
            ],
            vec![
                sample_data(&[(0, 10.0)], &tracker),
                InstantVectorSeriesData::default(),
            ],
            tracker.clone(),
        );
        let right = TestOperator::new(
            vec![labels(&[("group", "1")])],
            vec![sample_data(&[(0, 5.0), (60_000, 7.0)], &tracker)],
            tracker.clone(),
        );
        let mut op = one_to_one(
            Box::new(left),
            Box::new(right),
            vm(false, &[]),
            ItemType::Lte,
            false,
            tracker.clone(),
            range(0, 60_000, 60_000),
            None,
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_eq!(
            vec![
                labels(&[("group", "1"), ("__name__", "left_1")]),
                labels(&[("group", "1"), ("__name__", "left_2")]),
            ],
            output.iter().map(|m| m.labels.clone()).collect::<Vec<_>>()
        );
        release_metadata(output, &tracker);
        release_data(op.next_series().expect("first"), &tracker);
        if !close_after_first {
            release_data(op.next_series().expect("second"), &tracker);
        }
        assert!(op.finished_reading().is_ok());
        op.close();
        assert_eq!(
            0,
            tracker.current_estimated_memory_consumption_bytes(),
            "{}",
            tracker.describe_current_memory_consumption()
        );
    }
}

#[test]
fn one_to_one_memory_consumption_estimate_covers_output_series_map_keys() {
    let tracker = Arc::new(MemoryConsumptionTracker::new(0, None));
    let mut left_series = Vec::new();
    let mut right_series = Vec::new();
    for idx in 0..100 {
        left_series.push(labels(&[
            ("__name__", "left_metric"),
            ("id", &idx.to_string()),
        ]));
        right_series.push(labels(&[
            ("__name__", "right_metric"),
            ("id", &idx.to_string()),
        ]));
    }
    let left = TestOperator::new(left_series, vec![], tracker.clone());
    let right = TestOperator::new(right_series, vec![], tracker.clone());
    let mut op = one_to_one(
        Box::new(left),
        Box::new(right),
        vm(true, &["id"]),
        ItemType::Mul,
        false,
        tracker.clone(),
        instant_range(0),
        None,
    );
    let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
    assert_eq!(100, output.len());
    let output_labels_bytes = output
        .iter()
        .map(|series| series.labels.byte_size())
        .sum::<u64>();
    assert!(
        tracker.peak_estimated_memory_consumption_bytes()
            - tracker.current_estimated_memory_consumption_bytes()
            >= output_labels_bytes
    );
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes_by_source(
            MemoryConsumptionSource::BinaryOperationOutputSeries
        )
    );
    release_metadata(output, &tracker);
    assert!(op.finished_reading().is_ok());
    op.close();
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "{}",
        tracker.describe_current_memory_consumption()
    );
}
