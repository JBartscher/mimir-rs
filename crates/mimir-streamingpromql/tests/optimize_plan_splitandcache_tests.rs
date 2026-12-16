#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/*_test.go.

#![allow(dead_code, unused_imports, unused_mut)]

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::optimize::plan::kinds::{Function, ValueType};
use mimir_streamingpromql::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryPlan, QueryPlanVersion, QueryTimeRange,
    METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::node::{
    AggregateExpression, BinaryExpression, Cache, EvaluationRoot, MatrixSelector, PlanNode,
    StepInvariantExpression, Subquery, TimeRangeSplit, VectorSelector,
};
use mimir_streamingpromql::optimize::plan::splitandcache::OptimizationPass;
use mimir_streamingpromql::optimize::plan::splitandcache::{
    calculate_last_step_aligned_point, materialize_split_ranges,
    merge_series_metadata_from_metadata_sources, merge_series_metadata_from_sources,
    modifiers_allow_caching, CacheEntry, CacheLimits, CacheOperator, CacheStore, CachedExtent,
    InstantVectorBuffer, InstantVectorMaterializer, LimitsProvider, MemoryCache,
    ResultsCacheMetrics, SplitOrCacheOutputSeries, SplitRange, TimeRangeSplitMaterializer,
    TimeRangeSplitOperator, NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE,
    NOT_CACHABLE_REASON_TOO_NEW, NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE,
};
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;
use mimir_streamingpromql::types::data::{FPoint, HPoint, InstantVectorSeriesData, SeriesMetadata};
use mimir_streamingpromql::types::operator::{
    Error, InstantVectorOperator, Matcher, Operator, PrepareParams, SeriesOperator,
};
use mimir_streamingpromql::types::Annotations;
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn labels(idx: i64) -> Labels {
    Labels::from_strings(&["idx", &idx.to_string()])
}

fn metric(name: &str) -> Labels {
    Labels::from_strings(&["__name__", name])
}

fn metadata(idx: i64) -> SeriesMetadata {
    SeriesMetadata {
        labels: labels(idx),
        drop_name: false,
    }
}

fn series_data(points: &[(i64, f64)]) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: points
            .iter()
            .map(|(t, f)| FPoint { t: *t, f: *f })
            .collect(),
        histograms: Vec::new(),
    }
}

fn point_data(t: i64, value: f64) -> InstantVectorSeriesData {
    series_data(&[(t, value)])
}

fn histogram_data(t: i64, count: f64) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: Vec::new(),
        histograms: vec![HPoint {
            t,
            h: Some(Arc::new(FloatHistogram {
                count,
                ..Default::default()
            })),
        }],
    }
}

fn vector_selector(name: &str) -> PlanNode {
    PlanNode::vector_selector(vec![LabelMatcher::new(
        METRIC_NAME_LABEL,
        MatcherType::Equal,
        name,
    )])
}

fn matrix_selector(name: &str, range_ms: i64) -> PlanNode {
    PlanNode::matrix_selector(
        vec![LabelMatcher::new(
            METRIC_NAME_LABEL,
            MatcherType::Equal,
            name,
        )],
        range_ms,
    )
}

fn plan_with(root: PlanNode, time_range: QueryTimeRange) -> QueryPlan {
    QueryPlan::new(
        root,
        QueryParameters {
            time_range,
            ..Default::default()
        },
    )
}

fn cache_key_for(
    tenant: &str,
    node: &PlanNode,
    time_range: QueryTimeRange,
    params: &QueryParameters,
) -> Vec<u8> {
    mimir_streamingpromql::optimize::plan::splitandcache::compute_cache_key(
        tenant,
        node,
        &time_range,
        params,
        24 * HOUR,
    )
    .unwrap()
    .full
}

#[derive(Clone)]
struct RecordingMaterializer {
    ranges: Arc<std::sync::Mutex<Vec<QueryTimeRange>>>,
    operators: Arc<std::sync::Mutex<Vec<Arc<std::sync::Mutex<TestOperator>>>>>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl RecordingMaterializer {
    fn new(tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            ranges: Arc::new(std::sync::Mutex::new(Vec::new())),
            operators: Arc::new(std::sync::Mutex::new(Vec::new())),
            tracker,
        }
    }

    fn ranges(&self) -> Vec<QueryTimeRange> {
        self.ranges.lock().unwrap().clone()
    }
}

impl InstantVectorMaterializer for RecordingMaterializer {
    fn convert_node_to_instant_vector_operator(
        &mut self,
        _inner: &PlanNode,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn InstantVectorOperator>, Error> {
        self.ranges.lock().unwrap().push(time_range);
        let data = test_series_for_range(time_range);
        let mut operator = TestOperator::new(
            data.iter().map(|series| series.labels.clone()).collect(),
            data.into_iter().map(|series| series.data).collect(),
            Arc::clone(&self.tracker),
        );
        operator.drop_name = vec![false; operator.series.len()];
        let operator = Arc::new(std::sync::Mutex::new(operator));
        self.operators.lock().unwrap().push(Arc::clone(&operator));
        Ok(Box::new(SharedTestOperator(operator)))
    }
}

struct SharedTestOperator(Arc<std::sync::Mutex<TestOperator>>);

impl Operator for SharedTestOperator {
    fn expression_position(&self) -> PositionRange {
        self.0.lock().unwrap().expression_position()
    }

    fn close(&mut self) {
        self.0.lock().unwrap().close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.0.lock().unwrap().prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.0.lock().unwrap().after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.0.lock().unwrap().finished_reading()
    }

    fn finalize(
        &mut self,
    ) -> Result<
        (
            mimir_streamingpromql::types::OperatorEvaluationStats,
            Annotations,
        ),
        Error,
    > {
        self.0.lock().unwrap().finalize()
    }
}

impl SeriesOperator for SharedTestOperator {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.0.lock().unwrap().series_metadata(matchers, tracker)
    }
}

impl InstantVectorOperator for SharedTestOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.0.lock().unwrap().next_series()
    }
}

struct TestSeries {
    labels: Labels,
    data: InstantVectorSeriesData,
}

fn test_series_for_range(time_range: QueryTimeRange) -> Vec<TestSeries> {
    (0..2)
        .map(|series_idx| {
            let mut floats = Vec::new();
            let mut histograms = Vec::new();
            for idx in 0..time_range.step_count {
                let step_t = time_range.index_time(idx as i64);
                if step_t % (4 * MINUTE) == 0 {
                    histograms.push(HPoint {
                        t: step_t,
                        h: Some(Arc::new(FloatHistogram {
                            count: (step_t * 10) as f64,
                            ..Default::default()
                        })),
                    });
                } else {
                    floats.push(FPoint {
                        t: step_t,
                        f: (step_t * 10) as f64,
                    });
                }
            }
            TestSeries {
                labels: Labels::from_strings(&[
                    "__name__",
                    "test_metric",
                    "idx",
                    &series_idx.to_string(),
                ]),
                data: InstantVectorSeriesData { floats, histograms },
            }
        })
        .collect()
}

fn stats_for_range(
    time_range: QueryTimeRange,
) -> mimir_streamingpromql::types::OperatorEvaluationStats {
    let mut stats = mimir_streamingpromql::types::OperatorEvaluationStats::new(
        time_range,
        0,
        mimir_proto::statspb::SafeStats::new(),
    );
    for idx in 0..time_range.step_count {
        let step_t = time_range.index_time(idx as i64);
        stats
            .track_sample_for_instant_vector_selector(step_t, 100_000_000 + step_t, &[], 0)
            .unwrap();
    }
    stats
}

fn encoded_stats(
    time_range: QueryTimeRange,
) -> mimir_proto::streamingpromqlpb::types::EncodedOperatorEvaluationStats {
    stats_for_range(time_range).encode()
}

fn operator_for_range(
    series: Vec<Labels>,
    data: Vec<InstantVectorSeriesData>,
    time_range: QueryTimeRange,
    tracker: Arc<MemoryConsumptionTracker>,
) -> TestOperator {
    let mut operator = TestOperator::new(series, data, tracker);
    operator.evaluation_stats = Some(stats_for_range(time_range));
    operator
}

fn extent_for(
    time_range: QueryTimeRange,
    oldest_evaluation_time: i64,
    trace_id: &str,
) -> CachedExtent {
    let series = test_series_for_range(time_range);
    CachedExtent {
        start_t: time_range.start_t,
        end_t: time_range.end_t,
        series_metadata: series
            .iter()
            .map(|series| SeriesMetadata {
                labels: series.labels.clone(),
                drop_name: false,
            })
            .collect(),
        data: series.into_iter().map(|series| series.data).collect(),
        annotations: Default::default(),
        stats: encoded_stats(time_range),
        newest_evaluation_trace_id: trace_id.to_string(),
        oldest_evaluation_time,
    }
}

fn cache_operator(
    cache: Arc<MemoryCache>,
    materializer: RecordingMaterializer,
    time_range: QueryTimeRange,
    limits: CacheLimits,
    cache_unconsumed_results: bool,
) -> (CacheOperator, Arc<ResultsCacheMetrics>) {
    let tracker = tracker();
    let metrics = Arc::new(ResultsCacheMetrics::default());
    let mut operator = CacheOperator::new(
        CacheStore::new(cache, "tenant-a", 24 * HOUR),
        PlanNode::number(123.0),
        time_range,
        Arc::clone(&tracker),
        PositionRange::default(),
        QueryParameters {
            original_expression: "the_original_expression{}".into(),
            ..Default::default()
        },
        Arc::new(limits),
        24 * HOUR,
        0,
        Arc::clone(&metrics),
        cache_unconsumed_results,
    );
    operator.set_materializer(Box::new(materializer));
    operator.set_evaluation_time_ms(10 * HOUR);
    (operator, metrics)
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go::TestMergeSeriesMetadata
#[test]
fn test_merge_series_metadata() {
    let sources = vec![
        vec![metadata(0), metadata(1), metadata(2)],
        vec![metadata(0), metadata(1), metadata(2)],
        vec![metadata(0), metadata(1), metadata(2)],
    ];
    let (merged, output) = merge_series_metadata_from_metadata_sources(sources.clone()).unwrap();
    assert_eq!(sources[0], merged);
    assert_eq!(
        vec![
            SplitOrCacheOutputSeries {
                source_series_indices: vec![0, 0, 0]
            },
            SplitOrCacheOutputSeries {
                source_series_indices: vec![1, 1, 1]
            },
            SplitOrCacheOutputSeries {
                source_series_indices: vec![2, 2, 2]
            },
        ],
        output
    );

    let sources = vec![
        vec![metadata(0), metadata(1), metadata(2)],
        vec![metadata(3), metadata(4), metadata(5)],
        vec![metadata(6), metadata(7), metadata(8)],
    ];
    let (merged, output) = merge_series_metadata_from_metadata_sources(sources.clone()).unwrap();
    assert_eq!((0..9).map(metadata).collect::<Vec<_>>(), merged);
    assert_eq!(
        vec![
            vec![0, -1, -1],
            vec![1, -1, -1],
            vec![2, -1, -1],
            vec![-1, 0, -1],
            vec![-1, 1, -1],
            vec![-1, 2, -1],
            vec![-1, -1, 0],
            vec![-1, -1, 1],
            vec![-1, -1, 2],
        ],
        output
            .into_iter()
            .map(|series| series.source_series_indices)
            .collect::<Vec<_>>()
    );

    let sources = vec![
        vec![metadata(0), metadata(1), metadata(2)],
        vec![metadata(0), metadata(3)],
        vec![metadata(4), metadata(0), metadata(1)],
    ];
    let (merged, output) = merge_series_metadata_from_metadata_sources(sources).unwrap();
    assert_eq!((0..5).map(metadata).collect::<Vec<_>>(), merged);
    assert_eq!(
        vec![
            vec![0, 0, 1],
            vec![1, -1, 2],
            vec![2, -1, -1],
            vec![-1, 1, -1],
            vec![-1, -1, 0],
        ],
        output
            .into_iter()
            .map(|series| series.source_series_indices)
            .collect::<Vec<_>>()
    );

    let (merged, output) =
        merge_series_metadata_from_metadata_sources(vec![Vec::new(), Vec::new(), Vec::new()])
            .unwrap();
    assert!(merged.is_empty());
    assert_eq!(
        Vec::<Vec<i64>>::new(),
        output
            .into_iter()
            .map(|series| series.source_series_indices)
            .collect::<Vec<_>>()
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go::TestMergeSeriesMetadata_SingleSourceFastPath
#[test]
fn test_merge_series_metadata_single_source_fast_path() {
    let source = vec![metadata(0), metadata(1), metadata(2)];
    let (merged, output) =
        merge_series_metadata_from_metadata_sources(vec![source.clone()]).unwrap();
    assert_eq!(source, merged);
    assert!(output.is_empty());
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go::TestMergeSeriesMetadata_ConflictingDropNameValuesForSameSeries
#[test]
fn test_merge_series_metadata_conflicting_drop_name_values_for_same_series() {
    let mut with_drop = metadata(0);
    with_drop.drop_name = true;
    let err = merge_series_metadata_from_metadata_sources(vec![vec![metadata(0)], vec![with_drop]])
        .unwrap_err();
    assert_eq!(
        "series with labels {idx=\"0\"} has conflicting drop name values in different ranges / extents",
        err.to_string()
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go::TestMergeSeriesMetadata_PassesMatchersToSources
#[test]
fn test_merge_series_metadata_passes_matchers_to_sources() {
    struct TestSource {
        metadata: Vec<SeriesMetadata>,
        seen: Arc<std::sync::Mutex<Vec<Vec<Matcher>>>>,
    }
    impl mimir_streamingpromql::optimize::plan::splitandcache::SeriesMetadataSource for TestSource {
        fn series_metadata(&self, matchers: &[Matcher]) -> Result<Vec<SeriesMetadata>, Error> {
            self.seen.lock().unwrap().push(matchers.to_vec());
            Ok(self.metadata.clone())
        }
    }

    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sources = vec![
        TestSource {
            metadata: vec![metadata(0)],
            seen: Arc::clone(&seen),
        },
        TestSource {
            metadata: vec![metadata(1)],
            seen: Arc::clone(&seen),
        },
    ];
    let matchers = vec![Matcher::new(
        mimir_tsdb::matcher::MatchType::RegexMatch,
        "idx",
        "0|1",
    )];
    merge_series_metadata_from_sources(&sources, &matchers).unwrap();
    assert_eq!(vec![matchers.clone(), matchers], *seen.lock().unwrap());
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/node_test.go::TestMaterializeSplit
#[test]
fn test_materialize_split() {
    let cases = vec![
        (0, HOUR, 15_000, 24 * HOUR, vec![(0, HOUR)]),
        (0, HOUR, 15_000, 3 * HOUR, vec![(0, HOUR)]),
        (0, 24 * HOUR, 15_000, 24 * HOUR, vec![(0, 24 * HOUR)]),
        (0, 3 * HOUR, 15_000, 3 * HOUR, vec![(0, 3 * HOUR)]),
        (
            0,
            2 * 24 * HOUR,
            15_000,
            24 * HOUR,
            vec![(0, 24 * HOUR - 15_000), (24 * HOUR, 2 * 24 * HOUR)],
        ),
        (
            0,
            2 * 3 * HOUR,
            15_000,
            3 * HOUR,
            vec![(0, 3 * HOUR - 15_000), (3 * HOUR, 2 * 3 * HOUR)],
        ),
        (
            3 * HOUR,
            3 * 24 * HOUR,
            15_000,
            24 * HOUR,
            vec![
                (3 * HOUR, 24 * HOUR - 15_000),
                (24 * HOUR, 2 * 24 * HOUR - 15_000),
                (2 * 24 * HOUR, 3 * 24 * HOUR),
            ],
        ),
        (
            2 * HOUR,
            3 * 3 * HOUR,
            15_000,
            3 * HOUR,
            vec![
                (2 * HOUR, 3 * HOUR - 15_000),
                (3 * HOUR, 2 * 3 * HOUR - 15_000),
                (2 * 3 * HOUR, 3 * 3 * HOUR),
            ],
        ),
        (
            23 * HOUR + 48 * MINUTE,
            24 * HOUR + 3 * MINUTE,
            5 * MINUTE,
            24 * HOUR,
            vec![(23 * HOUR + 48 * MINUTE, 24 * HOUR + 3 * MINUTE)],
        ),
        (
            23 * HOUR + 48 * MINUTE,
            24 * HOUR,
            6 * MINUTE,
            24 * HOUR,
            vec![
                (23 * HOUR + 48 * MINUTE, 23 * HOUR + 54 * MINUTE),
                (24 * HOUR, 24 * HOUR),
            ],
        ),
        (
            0,
            3 * 24 * HOUR,
            24 * HOUR,
            24 * HOUR,
            vec![
                (0, 0),
                (24 * HOUR, 24 * HOUR),
                (2 * 24 * HOUR, 2 * 24 * HOUR),
                (3 * 24 * HOUR, 3 * 24 * HOUR),
            ],
        ),
        (
            22 * HOUR,
            7 * 24 * HOUR + 4 * HOUR,
            30 * HOUR,
            24 * HOUR,
            vec![
                (22 * HOUR, 22 * HOUR),
                (52 * HOUR, 52 * HOUR),
                (82 * HOUR, 82 * HOUR),
                (112 * HOUR, 112 * HOUR),
                (142 * HOUR, 142 * HOUR),
                (172 * HOUR, 172 * HOUR),
            ],
        ),
        (
            6 * HOUR,
            2 * 24 * HOUR + 14 * HOUR,
            12 * HOUR,
            24 * HOUR,
            vec![
                (6 * HOUR, 18 * HOUR),
                (30 * HOUR, 42 * HOUR),
                (54 * HOUR, 2 * 24 * HOUR + 14 * HOUR),
            ],
        ),
        (
            6 * HOUR,
            2 * 24 * HOUR + 18 * HOUR,
            10 * HOUR,
            24 * HOUR,
            vec![
                (6 * HOUR, 16 * HOUR),
                (26 * HOUR, 46 * HOUR),
                (56 * HOUR, 2 * 24 * HOUR + 18 * HOUR),
            ],
        ),
    ];

    for (start, end, step, split_interval, expected) in cases {
        let time_range = QueryTimeRange::new_range(start, end, step);
        let ranges = materialize_split_ranges(time_range, split_interval).unwrap();
        let actual = ranges
            .iter()
            .map(|range| (range.start_t, range.end_t))
            .collect::<Vec<_>>();
        assert_eq!(expected, actual, "start={start}, end={end}, step={step}");
    }

    let tracker = tracker();
    let inner = vector_selector("my_metric");
    let mut materializer = TimeRangeSplitMaterializer::new(true);
    let mut split_materializer = RecordingSplitMaterializer { ranges: Vec::new() };
    let result = materializer
        .materialize(
            &inner,
            QueryTimeRange::new_range(0, 3 * HOUR, 15_000),
            HOUR,
            Arc::clone(&tracker),
            &mut split_materializer,
        )
        .unwrap();
    assert_eq!(3, result.ranges.len());
    assert!(matches!(
        result.operator,
        mimir_streamingpromql::optimize::plan::splitandcache::MaterializedSplitOperator::Split(_)
    ));
    assert_eq!(3, materializer.split_queries_count);
    assert_eq!(1, materializer.split_requests_count);

    let mut single = TimeRangeSplitMaterializer::new(true);
    let result = single
        .materialize(
            &inner,
            QueryTimeRange::new_range(0, HOUR, 15_000),
            24 * HOUR,
            tracker,
            &mut split_materializer,
        )
        .unwrap();
    assert!(matches!(
        result.operator,
        mimir_streamingpromql::optimize::plan::splitandcache::MaterializedSplitOperator::Single(_)
    ));
}

struct RecordingSplitMaterializer {
    ranges: Vec<QueryTimeRange>,
}

impl mimir_streamingpromql::optimize::plan::splitandcache::SplitNodeMaterializer
    for RecordingSplitMaterializer
{
    fn materialize(
        &mut self,
        _inner: &PlanNode,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn InstantVectorOperator>, Error> {
        self.ranges.push(time_range);
        Ok(Box::new(TestOperator::new(
            vec![metric("my_metric")],
            vec![point_data(time_range.start_t, 1.0)],
            tracker(),
        )))
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/split_operator_test.go::TestSplitOperator
#[test]
fn test_split_operator() {
    let tracker = tracker();
    let ranges = vec![
        SplitRange::new(
            Box::new(operator_for_range(
                vec![labels(0), labels(1), labels(2)],
                vec![
                    series_data(&[(1, 10.0), (2, 20.0), (3, 30.0)]),
                    series_data(&[(1, 11.0), (2, 21.0), (3, 31.0)]),
                    series_data(&[(1, 12.0), (2, 22.0), (3, 32.0)]),
                ],
                QueryTimeRange::new_range(1, 3, 1),
                Arc::clone(&tracker),
            )),
            Arc::clone(&tracker),
        ),
        SplitRange::new(
            Box::new(operator_for_range(
                vec![labels(0), labels(3)],
                vec![
                    series_data(&[(4, 40.0), (5, 50.0), (6, 60.0)]),
                    series_data(&[(4, 41.0), (5, 51.0), (6, 61.0)]),
                ],
                QueryTimeRange::new_range(4, 6, 1),
                Arc::clone(&tracker),
            )),
            Arc::clone(&tracker),
        ),
        SplitRange::new(
            Box::new(operator_for_range(
                vec![labels(4), labels(0), labels(1)],
                vec![
                    series_data(&[(7, 72.0)]),
                    series_data(&[(7, 70.0)]),
                    series_data(&[(7, 71.0)]),
                ],
                QueryTimeRange::new_range(7, 9, 1),
                Arc::clone(&tracker),
            )),
            Arc::clone(&tracker),
        ),
    ];
    let mut operator = TimeRangeSplitOperator::new(
        ranges,
        Arc::clone(&tracker),
        QueryTimeRange::new_range(1, 9, 1),
    );
    let metadata = operator.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    assert_eq!(
        (0..5)
            .map(|idx| metadata[idx].labels.clone())
            .collect::<Vec<_>>(),
        (0..5).map(labels).collect::<Vec<_>>()
    );

    let expected = vec![
        series_data(&[
            (1, 10.0),
            (2, 20.0),
            (3, 30.0),
            (4, 40.0),
            (5, 50.0),
            (6, 60.0),
            (7, 70.0),
        ]),
        series_data(&[(1, 11.0), (2, 21.0), (3, 31.0), (7, 71.0)]),
        series_data(&[(1, 12.0), (2, 22.0), (3, 32.0)]),
        series_data(&[(4, 41.0), (5, 51.0), (6, 61.0)]),
        series_data(&[(7, 72.0)]),
    ];
    for expected in expected {
        let actual = operator.next_series().unwrap();
        assert_eq!(expected.floats, actual.floats);
        assert_eq!(expected.histograms, actual.histograms);
    }
    assert!(operator.next_series().unwrap_err().is_eos());

    let mut stats = operator.finalize().unwrap().0;
    stats.close();
    operator.close();
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/split_operator_test.go::TestSplitOperator_ConflictingDropNameValuesForSameSeries
#[test]
fn test_split_operator_conflicting_drop_name_values_for_same_series() {
    let tracker = tracker();
    let mut range1 = TestOperator::new(
        vec![labels(0)],
        vec![point_data(1, 1.0)],
        Arc::clone(&tracker),
    );
    range1.drop_name = vec![true];
    let range2 = TestOperator::new(
        vec![labels(0)],
        vec![point_data(2, 2.0)],
        Arc::clone(&tracker),
    );
    let mut operator = TimeRangeSplitOperator::new(
        vec![
            SplitRange::new(Box::new(range1), Arc::clone(&tracker)),
            SplitRange::new(Box::new(range2), Arc::clone(&tracker)),
        ],
        tracker,
        QueryTimeRange::new_instant(0),
    );
    let err = operator
        .series_metadata(&[], Arc::clone(&operator.tracker))
        .unwrap_err();
    assert_eq!(
        "series with labels {idx=\"0\"} has conflicting drop name values in different ranges / extents",
        err.to_string()
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/split_operator_test.go::TestSplitOperator_FinishedReadingCalledWithoutCallingSeriesMetadata
#[test]
fn test_split_operator_finished_reading_called_without_calling_series_metadata() {
    let tracker = tracker();
    let mut operator = TimeRangeSplitOperator::new(
        vec![
            SplitRange::new(
                Box::new(TestOperator::new(
                    vec![labels(0)],
                    vec![point_data(1, 1.0)],
                    Arc::clone(&tracker),
                )),
                Arc::clone(&tracker),
            ),
            SplitRange::new(
                Box::new(TestOperator::new(
                    vec![labels(0)],
                    vec![point_data(2, 2.0)],
                    Arc::clone(&tracker),
                )),
                Arc::clone(&tracker),
            ),
        ],
        tracker,
        QueryTimeRange::new_instant(0),
    );
    operator
        .prepare(&PrepareParams::default(), Arc::clone(&operator.tracker))
        .unwrap();
    operator.after_prepare().unwrap();
    operator.finished_reading().unwrap();
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/optimization_pass_test.go::TestOptimizationPass
#[test]
fn test_optimization_pass() {
    let time_range = QueryTimeRange::new_range(2 * HOUR, 50 * HOUR, HOUR);
    let straddles = QueryTimeRange::new_range(2 * 24 * HOUR - HOUR, 2 * 24 * HOUR + HOUR, MINUTE);
    let entirely_new = QueryTimeRange::new_range(2 * 24 * HOUR, 2 * 24 * HOUR + MINUTE, MINUTE);

    let mut pass = OptimizationPass::new(true, 24 * HOUR, true);
    pass.override_time_now(2 * 24 * HOUR);
    pass.max_cache_freshness_ms = HOUR;
    let plan = pass
        .apply(
            plan_with(vector_selector("foo"), time_range),
            QueryPlanVersion::V21,
        )
        .unwrap();
    let PlanNode::TimeRangeSplit(split) = &plan.root else {
        panic!("expected TimeRangeSplit")
    };
    assert_eq!(24 * HOUR, split.split_interval_ms);
    let PlanNode::Cache(cache) = split.inner.as_ref() else {
        panic!("expected Cache")
    };
    assert!(matches!(cache.inner.as_ref(), PlanNode::VectorSelector(_)));
    assert_eq!(1, pass.cache_attempted);
    assert!(pass.cache_skipped.is_empty());

    let mut pass = OptimizationPass::new(false, 24 * HOUR, true);
    let plan = pass
        .apply(
            plan_with(vector_selector("foo"), time_range),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(matches!(plan.root, PlanNode::Cache(_)));

    let mut pass = OptimizationPass::new(true, 24 * HOUR, false);
    let plan = pass
        .apply(
            plan_with(vector_selector("foo"), time_range),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(matches!(plan.root, PlanNode::TimeRangeSplit(_)));
    assert!(
        matches!(plan.root, PlanNode::TimeRangeSplit(split) if matches!(split.inner.as_ref(), PlanNode::VectorSelector(_)))
    );
    assert_eq!(0, pass.cache_attempted);

    let mut pass = OptimizationPass::new(false, 24 * HOUR, false);
    let plan = pass
        .apply(
            plan_with(vector_selector("foo"), time_range),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(matches!(plan.root, PlanNode::VectorSelector(_)));

    let mut pass = OptimizationPass::new(true, 24 * HOUR, true);
    pass.override_time_now(2 * 24 * HOUR);
    pass.max_cache_freshness_ms = HOUR;
    let plan = pass
        .apply(
            plan_with(vector_selector("foo"), entirely_new),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(
        matches!(plan.root, PlanNode::TimeRangeSplit(split) if matches!(split.inner.as_ref(), PlanNode::VectorSelector(_)))
    );
    assert_eq!(vec![NOT_CACHABLE_REASON_TOO_NEW], pass.cache_skipped);

    let mut pass = OptimizationPass::new(true, 24 * HOUR, true);
    pass.override_time_now(2 * 24 * HOUR);
    pass.max_cache_freshness_ms = HOUR;
    let plan = pass
        .apply(
            plan_with(vector_selector("foo"), straddles),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(
        matches!(plan.root, PlanNode::TimeRangeSplit(split) if matches!(split.inner.as_ref(), PlanNode::Cache(_)))
    );

    let unaligned = QueryTimeRange::new_range(HOUR + MINUTE, 20 * HOUR + MINUTE, HOUR);
    let mut pass = OptimizationPass::new(true, 24 * HOUR, true);
    pass.override_time_now(2 * 24 * HOUR);
    pass.max_cache_freshness_ms = HOUR;
    let plan = pass
        .apply(
            plan_with(vector_selector("foo"), unaligned),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(
        matches!(plan.root, PlanNode::TimeRangeSplit(split) if matches!(split.inner.as_ref(), PlanNode::VectorSelector(_)))
    );
    assert_eq!(
        vec![NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE],
        pass.cache_skipped
    );

    let mut pass = OptimizationPass::new(true, 24 * HOUR, true);
    pass.override_time_now(2 * 24 * HOUR);
    pass.max_cache_freshness_ms = HOUR;
    let mut node = vector_selector("foo");
    let PlanNode::VectorSelector(selector) = &mut node else {
        unreachable!()
    };
    selector.offset_ms = -HOUR;
    let plan = pass
        .apply(plan_with(node, time_range), QueryPlanVersion::V21)
        .unwrap();
    assert!(
        matches!(plan.root, PlanNode::TimeRangeSplit(split) if matches!(split.inner.as_ref(), PlanNode::VectorSelector(_)))
    );
    assert_eq!(
        vec![NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE],
        pass.cache_skipped
    );

    let mut pass = OptimizationPass::new(true, 24 * HOUR, true);
    pass.override_time_now(2 * 24 * HOUR);
    pass.max_cache_freshness_ms = HOUR;
    let plan = pass
        .apply(
            plan_with(
                PlanNode::StepInvariantExpression(StepInvariantExpression {
                    inner: Box::new(vector_selector("foo")),
                }),
                time_range,
            ),
            QueryPlanVersion::V21,
        )
        .unwrap();
    let PlanNode::TimeRangeSplit(split) = &plan.root else {
        panic!("expected split")
    };
    let PlanNode::Cache(cache) = split.inner.as_ref() else {
        panic!("expected cache")
    };
    let PlanNode::StepInvariantExpression(step_invariant) = cache.inner.as_ref() else {
        panic!("expected step-invariant expression")
    };
    assert!(matches!(
        step_invariant.inner.as_ref(),
        PlanNode::Duplicate(_)
    ));

    assert!(
        mimir_streamingpromql::optimize::plan::splitandcache::is_step_aligned(
            &QueryTimeRange::new_range(0, HOUR, MINUTE)
        )
    );
    assert!(
        !mimir_streamingpromql::optimize::plan::splitandcache::is_step_aligned(
            &QueryTimeRange::new_range(1, HOUR, MINUTE)
        )
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/optimization_pass_test.go::TestOptimizationPass_EvaluationRoots
#[test]
fn test_optimization_pass_evaluation_roots() {
    let time_range = QueryTimeRange::new_instant(30 * HOUR);
    let root = PlanNode::Subquery(Subquery {
        inner: Box::new(PlanNode::EvaluationRoot(EvaluationRoot {
            inner: Box::new(PlanNode::aggregate(
                mimir_streamingpromql::optimize::plan::kinds::AggregationOperation::Sum,
                vector_selector("foo"),
            )),
        })),
        range_ms: 2 * HOUR,
        offset_ms: 0,
        timestamp_ms: None,
        step_ms: MINUTE,
    });
    let mut pass = OptimizationPass::new(true, 24 * HOUR, true);
    pass.override_time_now(30 * HOUR);
    pass.max_cache_freshness_ms = HOUR;
    let plan = pass
        .apply(plan_with(root, time_range), QueryPlanVersion::V21)
        .unwrap();
    let PlanNode::Subquery(subquery) = &plan.root else {
        panic!("expected outer subquery")
    };
    let PlanNode::EvaluationRoot(inner) = subquery.inner.as_ref() else {
        panic!("expected inner evaluation root")
    };
    assert!(matches!(inner.inner.as_ref(), PlanNode::TimeRangeSplit(_)));
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/cache_operator_test.go::TestCacheOperator_CacheKey
#[test]
fn test_cache_operator_cache_key() {
    let time_zero = 0;
    let original_step = MINUTE;
    let original_start = time_zero + 48 * HOUR + MINUTE;
    let original_end = original_start + 72 * HOUR + 10 * MINUTE;
    let original_range = QueryTimeRange::new_range(original_start, original_end, original_step);
    let node = PlanNode::number(123.0);
    let params = QueryParameters {
        original_expression: "some_expression".into(),
        time_range: QueryTimeRange::new_range(MINUTE, 8 * 24 * HOUR, MINUTE),
        enable_delayed_name_removal: false,
        lookback_delta_ms: 5 * MINUTE,
        cache_disabled: false,
    };
    let original = cache_key_for("user-1234", &node, original_range, &params);
    assert_eq!(
        original,
        cache_key_for("user-1234", &node, original_range, &params)
    );
    assert_ne!(
        original,
        cache_key_for("another-user", &node, original_range, &params)
    );
    assert_eq!(
        original,
        cache_key_for(
            "user-1234",
            &node,
            QueryTimeRange::new_range(original_start + HOUR, original_end + HOUR, original_step),
            &params
        )
    );
    assert_ne!(
        original,
        cache_key_for(
            "user-1234",
            &node,
            QueryTimeRange::new_range(original_start + 24 * HOUR, original_end, original_step),
            &params
        )
    );
    assert_ne!(
        original,
        cache_key_for(
            "user-1234",
            &node,
            QueryTimeRange::new_range(original_start, original_end, 2 * original_step),
            &params
        )
    );

    let mut different_range = params.clone();
    different_range.time_range = QueryTimeRange::new_range(200 * MINUTE, 8 * 24 * HOUR, MINUTE);
    assert_eq!(
        original,
        cache_key_for("user-1234", &node, original_range, &different_range)
    );

    let offset = QueryTimeRange::new_range(original_start + 10_000, original_end, original_step);
    let offset_key = cache_key_for("user-1234", &node, offset, &params);
    assert_ne!(original, offset_key);
    assert_eq!(
        offset_key,
        cache_key_for(
            "user-1234",
            &node,
            QueryTimeRange::new_range(
                original_start + 10_000 + 10 * original_step,
                original_end,
                original_step
            ),
            &params
        )
    );
    assert_ne!(
        offset_key,
        cache_key_for(
            "user-1234",
            &node,
            QueryTimeRange::new_range(
                original_start + 10_000 + 24 * HOUR,
                original_end,
                original_step
            ),
            &params
        )
    );

    let mut lookback = params.clone();
    lookback.lookback_delta_ms += MINUTE;
    assert_ne!(
        original,
        cache_key_for("user-1234", &node, original_range, &lookback)
    );
    let mut delayed = params.clone();
    delayed.enable_delayed_name_removal = true;
    assert_ne!(
        original,
        cache_key_for("user-1234", &node, original_range, &delayed)
    );
    let mut expression = params.clone();
    expression.original_expression = "different_expression".into();
    assert_ne!(
        original,
        cache_key_for("user-1234", &node, original_range, &expression)
    );
    assert_ne!(
        original,
        cache_key_for(
            "user-1234",
            &PlanNode::number(456.0),
            original_range,
            &params
        )
    );
    assert_eq!(
        original,
        cache_key_for("user-1234", &node, original_range, &params)
    );
}
