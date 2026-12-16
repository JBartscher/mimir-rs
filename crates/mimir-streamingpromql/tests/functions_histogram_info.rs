#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/functions/histogram_function_test.go::TestHistogramFunction_ReturnsGroupsFinishedFirstEarliest
// Upstream: pkg/streamingpromql/operators/functions/histogram_function_test.go::TestHistogramFunction_MemoryTracking
// Upstream: pkg/streamingpromql/operators/functions/histogram_function_test.go::TestHistogramQuantilesFunction_MemoryTracking
// Upstream: pkg/streamingpromql/operators/functions/info_test.go::TestFilterInfoInnerMatchers
// Upstream: pkg/streamingpromql/operators/functions/info_test.go::TestInfoFunction_SignatureKey
// Upstream: pkg/streamingpromql/operators/functions/info_test.go::TestInfoGroupWalker
// Upstream: pkg/streamingpromql/operators/functions/info_test.go::TestInfoSignature_CompleteAndInfoGroupLookup

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::functions::histogram_function::HistogramFunction;
use mimir_streamingpromql::operators::functions::info_combine::filter_info_inner_matchers;
use mimir_streamingpromql::operators::functions::info_group::{
    complete_signature, make_label_sets_hash, InfoGroupLookup, InfoGroupWalker, InfoSeries,
    InfoSignature, INNER_SERIES_HASH_ID,
};
use mimir_streamingpromql::types::pool::LabelsMemoryAccounting;
use mimir_streamingpromql::types::{
    Annotations, Error, FPoint, InstantVectorOperator, InstantVectorSeriesData, Matcher, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, ScalarData, ScalarOperator,
    SeriesMetadata, SeriesOperator,
};
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;

struct TestInstant {
    metadata: Vec<SeriesMetadata>,
    data: Vec<InstantVectorSeriesData>,
    index: usize,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl Operator for TestInstant {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }
    fn close(&mut self) {}
    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok((
            OperatorEvaluationStats::new(
                QueryTimeRange::new_instant(0),
                0,
                mimir_proto::statspb::SafeStats::new(),
            ),
            Annotations::new(),
        ))
    }
}
impl SeriesOperator for TestInstant {
    fn series_metadata(
        &mut self,
        _: &[mimir_streamingpromql::types::Matcher],
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut metadata = mimir_streamingpromql::types::pool::get_series_metadata_slice(
            self.metadata.len(),
            &self.tracker,
        )?;
        for item in &self.metadata {
            self.tracker
                .increase_memory_consumption_for_labels_compat(&item.labels)?;
            metadata.push(item.clone());
        }
        Ok(metadata)
    }
}
impl InstantVectorOperator for TestInstant {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.index >= self.data.len() {
            return Ok(InstantVectorSeriesData::default());
        }
        let out = std::mem::take(&mut self.data[self.index]);
        self.index += 1;
        Ok(out)
    }
}

struct Scalar;
impl Operator for Scalar {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }
    fn close(&mut self) {}
    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok((
            OperatorEvaluationStats::new(
                QueryTimeRange::new_instant(0),
                0,
                mimir_proto::statspb::SafeStats::new(),
            ),
            Annotations::new(),
        ))
    }
}
impl ScalarOperator for Scalar {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        Ok(ScalarData::default())
    }
}

#[test]
fn test_histogram_function_returns_groups_finished_first_earliest() {
    let input = [
        Labels::from_strings(&["__name__", "series", "le", "1"]),
        Labels::from_strings(&["__name__", "series", "le", "2"]),
        Labels::from_strings(&["__name__", "series", "le", "4"]),
        Labels::from_strings(&["__name__", "series", "le", "8"]),
        Labels::from_strings(&["__name__", "series", "le", "16"]),
        Labels::from_strings(&["__name__", "series", "le", "+Inf"]),
    ];
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let inner = TestInstant {
        metadata: input
            .iter()
            .map(|labels| SeriesMetadata {
                labels: labels.clone(),
                drop_name: false,
            })
            .collect(),
        data: Vec::new(),
        index: 0,
        tracker: Arc::clone(&tracker),
    };
    let mut op = HistogramFunction::new_quantile(
        Box::new(Scalar),
        Box::new(inner),
        tracker,
        PositionRange::default(),
        QueryTimeRange::new_instant(0),
        false,
    );
    let metadata = op
        .series_metadata(&[], Arc::new(MemoryConsumptionTracker::unlimited()))
        .unwrap();
    let expected = vec![
        Labels::from_strings(&["le", "1"]),
        Labels::from_strings(&["le", "2"]),
        Labels::from_strings(&["le", "4"]),
        Labels::from_strings(&["le", "8"]),
        Labels::from_strings(&["le", "16"]),
        Labels::empty(),
        Labels::from_strings(&["le", "+Inf"]),
    ];
    assert_eq!(
        metadata.into_iter().map(|m| m.labels).collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn test_histogram_function_memory_tracking() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let input = [
        Labels::from_strings(&["__name__", "series", "le", "0.1"]),
        Labels::from_strings(&["__name__", "series", "le", "1"]),
        Labels::from_strings(&["__name__", "series", "le", "10"]),
        Labels::from_strings(&["__name__", "series", "le", "+Inf"]),
    ];
    let inner = TestInstant {
        metadata: input
            .iter()
            .map(|labels| SeriesMetadata {
                labels: labels.clone(),
                drop_name: false,
            })
            .collect(),
        data: Vec::new(),
        index: 0,
        tracker: Arc::clone(&tracker),
    };
    let mut op = HistogramFunction::new_quantile(
        Box::new(Scalar),
        Box::new(inner),
        Arc::clone(&tracker),
        PositionRange::default(),
        QueryTimeRange::new_instant(0),
        false,
    );
    let _ = op.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            mimir_proto::client::streaming::MemoryConsumptionSource::SeriesGroupPairSlices
        ),
        4 * 40
    );
    op.finished_reading().unwrap();
    op.close();
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            mimir_proto::client::streaming::MemoryConsumptionSource::SeriesGroupPairSlices
        ),
        0
    );
}

#[test]
fn test_histogram_quantiles_function_memory_tracking() {
    use mimir_streamingpromql::operators::functions::histogram_function::HistogramQuantilesFunction;
    struct StrOp;
    impl Operator for StrOp {
        fn expression_position(&self) -> PositionRange {
            PositionRange::default()
        }
        fn close(&mut self) {}
        fn prepare(
            &mut self,
            _: &PrepareParams,
            _: Arc<MemoryConsumptionTracker>,
        ) -> Result<(), Error> {
            Ok(())
        }
        fn after_prepare(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn finished_reading(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
            Ok((
                OperatorEvaluationStats::new(
                    QueryTimeRange::new_instant(0),
                    0,
                    mimir_proto::statspb::SafeStats::new(),
                ),
                Annotations::new(),
            ))
        }
    }
    impl mimir_streamingpromql::types::StringOperator for StrOp {
        fn get_value(&self) -> String {
            "q".to_string()
        }
    }
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let input = [
        Labels::from_strings(&["__name__", "series", "le", "0.1"]),
        Labels::from_strings(&["__name__", "series", "le", "1"]),
        Labels::from_strings(&["__name__", "series", "le", "10"]),
        Labels::from_strings(&["__name__", "series", "le", "+Inf"]),
    ];
    let inner = TestInstant {
        metadata: input
            .iter()
            .map(|labels| SeriesMetadata {
                labels: labels.clone(),
                drop_name: false,
            })
            .collect(),
        data: Vec::new(),
        index: 0,
        tracker: Arc::clone(&tracker),
    };
    let mut op = HistogramQuantilesFunction::new(
        vec![Box::new(Scalar), Box::new(Scalar)],
        Box::new(StrOp),
        Box::new(inner),
        Arc::clone(&tracker),
        PositionRange::default(),
        QueryTimeRange::new_instant(0),
        false,
    );
    let _ = op.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            mimir_proto::client::streaming::MemoryConsumptionSource::SeriesGroupPairSlices
        ),
        4 * 40
    );
    op.finished_reading().unwrap();
    op.close();
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            mimir_proto::client::streaming::MemoryConsumptionSource::SeriesGroupPairSlices
        ),
        0
    );
}

#[test]
fn test_filter_info_inner_matchers() {
    let matchers = vec![
        Matcher::new(MatchType::RegexMatch, "__name__", "metric_total"),
        Matcher::new(MatchType::RegexMatch, "cluster", "one"),
        Matcher::new(MatchType::RegexMatch, "data", "info"),
    ];
    let data_label_matchers = vec![
        Matcher::new(MatchType::Equal, "__name__", "target_info"),
        Matcher::new(MatchType::RegexMatch, "data", ".+"),
    ];
    let expected = vec![
        Matcher::new(MatchType::RegexMatch, "__name__", "metric_total"),
        Matcher::new(MatchType::RegexMatch, "cluster", "one"),
    ];
    assert_eq!(
        filter_info_inner_matchers(&matchers, &data_label_matchers),
        expected
    );
}

#[test]
fn test_info_function_signature_key() {
    use mimir_streamingpromql::operators::functions::info_combine::signature_key;
    let mut buf = Vec::new();
    let labels = Labels::from_strings(&[
        "__name__", "metric", "env", "prod", "instance", "a", "job", "1", "zone", "z",
    ]);
    let expected = Labels::from_strings(&["instance", "a", "job", "1"]);
    let mut expected_bytes = Vec::new();
    expected.bytes(&mut expected_bytes);
    assert_eq!(signature_key(&labels, &mut buf), expected_bytes);
}

#[test]
fn test_info_group_walker() {
    let target_info = Labels::from_strings(&[
        "__name__",
        "target_info",
        "instance",
        "a",
        "job",
        "1",
        "env",
        "prod",
    ]);
    let updated = Labels::from_strings(&[
        "__name__",
        "target_info",
        "instance",
        "a",
        "job",
        "1",
        "env",
        "staging",
    ]);
    let signature = InfoSignature {
        series: vec![
            InfoSeries {
                labels: target_info.clone(),
                metric_index: 0,
                floats: vec![
                    FPoint::new(1000, 1.0),
                    FPoint::new(2000, 1.0),
                    FPoint::new(3000, 2.0),
                ],
            },
            InfoSeries {
                labels: updated.clone(),
                metric_index: 0,
                floats: vec![
                    FPoint::new(2000, 2.0),
                    FPoint::new(3000, 3.0),
                    FPoint::new(4000, 4.0),
                ],
            },
        ],
        ..InfoSignature::default()
    };
    let mut walker = InfoGroupWalker::default();
    walker.reset(signature.series.len(), 1);
    let (_, changed, _) = walker.next(&signature).unwrap();
    assert!(changed);
    assert_eq!(walker.label_sets, vec![target_info]);
    let (_, changed, _) = walker.next(&signature).unwrap();
    assert!(changed);
    assert_eq!(walker.label_sets, vec![updated]);
}

#[test]
fn test_info_signature_complete_and_info_group_lookup() {
    let target_info = Labels::from_strings(&[
        "__name__",
        "target_info",
        "instance",
        "a",
        "job",
        "1",
        "env",
        "prod",
    ]);
    let build_info = Labels::from_strings(&[
        "__name__",
        "build_info",
        "instance",
        "a",
        "job",
        "1",
        "version",
        "1",
    ]);
    let tracker = MemoryConsumptionTracker::unlimited();
    let mut target_floats =
        mimir_streamingpromql::types::pool::get_fpoint_slice(3, &tracker).unwrap();
    target_floats.extend_from_slice(&[
        FPoint::new(1000, 1.0),
        FPoint::new(2000, 2.0),
        FPoint::new(3000, 3.0),
    ]);
    let mut build_floats =
        mimir_streamingpromql::types::pool::get_fpoint_slice(2, &tracker).unwrap();
    build_floats.extend_from_slice(&[FPoint::new(2000, 2.0), FPoint::new(4000, 4.0)]);
    let mut signature = InfoSignature {
        series: vec![
            InfoSeries {
                labels: target_info.clone(),
                metric_index: 0,
                floats: target_floats,
            },
            InfoSeries {
                labels: build_info.clone(),
                metric_index: 1,
                floats: build_floats,
            },
        ],
        ..InfoSignature::default()
    };
    let mut walker = InfoGroupWalker::default();
    let mut hash_ids = HashMap::new();
    hash_ids.insert("inner".to_string(), INNER_SERIES_HASH_ID);
    complete_signature(
        &mut signature,
        &mut walker,
        2,
        1000,
        &mut hash_ids,
        &tracker,
    )
    .unwrap();
    assert!(signature.series.is_empty());
    assert!(signature
        .label_sets_by_hash
        .as_ref()
        .unwrap()
        .contains_key(&make_label_sets_hash(&[
            target_info.clone(),
            build_info.clone()
        ])));

    let mut lookup = InfoGroupLookup::default();
    lookup.reset(Some(&signature));
    assert_eq!(lookup.at(0), INNER_SERIES_HASH_ID);
    let mut seen = HashSet::new();
    for t in [1000, 2000, 3000, 4000, 5000] {
        seen.insert(lookup.at(t));
    }
    assert!(seen.contains(&INNER_SERIES_HASH_ID));
    let _: Option<FloatHistogram> = None;
}
