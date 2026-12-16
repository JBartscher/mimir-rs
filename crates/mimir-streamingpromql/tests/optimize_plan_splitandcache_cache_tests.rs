//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/*_test.go.

#![allow(dead_code)]

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::optimize::plan::kinds::{Function, ValueType};
use mimir_streamingpromql::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryPlan, QueryTimeRange, METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::node::{
    AggregateExpression, BinaryExpression, Cache, MatrixSelector, PlanNode, TimeRangeSplit,
    VectorSelector,
};
use mimir_streamingpromql::optimize::plan::splitandcache::{
    calculate_last_step_aligned_point, materialize_split_ranges, modifiers_allow_caching,
    CacheEntry, CacheLimits, CacheOperator, CacheStore, CachedExtent, InstantVectorBuffer,
    InstantVectorMaterializer, MemoryCache, ResultsCacheMetrics, SplitRange,
    TimeRangeSplitOperator,
};
use mimir_streamingpromql::types::data::{FPoint, HPoint, InstantVectorSeriesData, SeriesMetadata};
use mimir_streamingpromql::types::operator::{
    Error, InstantVectorOperator, Matcher, Operator, PrepareParams, SeriesOperator,
};
use mimir_streamingpromql::types::pool::{get_fpoint_slice, get_hpoint_slice};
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
    annotations: Annotations,
}

impl RecordingMaterializer {
    fn new(tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            ranges: Arc::new(std::sync::Mutex::new(Vec::new())),
            operators: Arc::new(std::sync::Mutex::new(Vec::new())),
            tracker,
            annotations: Annotations::new(),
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
        let data = test_series_for_range(time_range, &self.tracker);
        let mut operator = TestOperator::new(
            data.iter().map(|series| series.labels.clone()).collect(),
            data.into_iter().map(|series| series.data).collect(),
            Arc::clone(&self.tracker),
        );
        operator.evaluation_stats = Some(stats_for_range(time_range));
        operator.annotations = self.annotations.clone();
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

fn test_series_for_range(
    time_range: QueryTimeRange,
    tracker: &Arc<MemoryConsumptionTracker>,
) -> Vec<TestSeries> {
    (0..2)
        .map(|series_idx| {
            let mut floats = get_fpoint_slice(time_range.step_count, tracker).unwrap();
            let mut histograms = get_hpoint_slice(time_range.step_count, tracker).unwrap();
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

fn extent_for(
    time_range: QueryTimeRange,
    oldest_evaluation_time: i64,
    trace_id: &str,
    tracker: &Arc<MemoryConsumptionTracker>,
) -> CachedExtent {
    let series = test_series_for_range(time_range, tracker);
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
    let tracker = materializer.tracker.clone();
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

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/cache_operator_test.go::TestCacheOperator
#[test]
fn test_cache_operator() {
    let tracker = tracker();
    let cache = Arc::new(MemoryCache::new());
    let materializer = RecordingMaterializer::new(Arc::clone(&tracker));
    let time_range = QueryTimeRange::new_range(10 * MINUTE, 20 * MINUTE, MINUTE);
    let limits = CacheLimits {
        min_results_cache_ttl_ms: 180 * MINUTE,
        min_out_of_order_results_cache_ttl_ms: 8 * MINUTE,
        max_cache_freshness_ms: 5 * MINUTE,
        max_out_of_order_time_window_ms: 10 * MINUTE,
        allow_caching_unaligned_queries: false,
    };
    let (mut operator, _metrics) = cache_operator(
        Arc::clone(&cache),
        materializer.clone(),
        time_range,
        limits.clone(),
        true,
    );
    operator.set_evaluation_time_ms(10 * HOUR);
    operator.set_newest_evaluation_trace_id("new-trace");

    operator
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    assert_eq!(vec![time_range], materializer.ranges());
    operator.after_prepare().unwrap();
    let series = operator.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    assert_eq!(2, series.len());
    for expected in test_series_for_range(time_range, &tracker) {
        let actual = operator.next_series().unwrap();
        assert_eq!(expected.data.floats, actual.floats);
        assert_eq!(expected.data.histograms, actual.histograms);
    }
    assert!(operator.next_series().unwrap_err().is_eos());
    operator.finished_reading().unwrap();
    let mut stats = operator.finalize().unwrap().0;
    stats.close();
    operator.close();

    assert_eq!(1, cache.len());
    let entry =
        CacheEntry::unmarshal(&cache.entries().get(operator.hashed_key()).unwrap().value).unwrap();
    assert_eq!(operator.key(), entry.cache_key.as_slice());
    assert_eq!(1, entry.extents.len());
    let extent = &entry.extents[0];
    assert_eq!(time_range.start_t, extent.start_t);
    assert_eq!(time_range.end_t, extent.end_t);
    assert_eq!("new-trace", extent.newest_evaluation_trace_id);
    assert_eq!(2, extent.series_metadata.len());
    assert_eq!(2, extent.data.len());

    // A second operator should read the cached extents without materializing.
    let materializer2 = RecordingMaterializer::new(Arc::clone(&tracker));
    let (mut second, _) = cache_operator(cache, materializer2.clone(), time_range, limits, true);
    second.set_evaluation_time_ms(10 * HOUR);
    second
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    assert!(materializer2.ranges().is_empty());
    let series = second.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    assert_eq!(2, series.len());
    for expected in test_series_for_range(time_range, &tracker) {
        let actual = second.next_series().unwrap();
        assert_eq!(expected.data.floats, actual.floats);
        assert_eq!(expected.data.histograms, actual.histograms);
    }
    second.finished_reading().unwrap();
    second.close();
}

#[test]
fn test_cache_operator_partial_hit_sort_warning_matches_upstream_duplicate() {
    let tracker = tracker();
    let cache = Arc::new(MemoryCache::new());
    let limits = CacheLimits {
        min_results_cache_ttl_ms: 180 * MINUTE,
        min_out_of_order_results_cache_ttl_ms: 8 * MINUTE,
        max_cache_freshness_ms: 5 * MINUTE,
        max_out_of_order_time_window_ms: 10 * MINUTE,
        allow_caching_unaligned_queries: false,
    };
    let mut live = Annotations::new();
    live.add(
        mimir_streamingpromql::types::annotations::new_sort_in_range_query_warning(PositionRange {
            start: 0,
            end: 18,
        }),
    );

    let run = |range: QueryTimeRange, expect_live_ranges: usize| {
        let mut materializer = RecordingMaterializer::new(Arc::clone(&tracker));
        materializer.annotations = live.clone();
        let (mut operator, _) = cache_operator(
            Arc::clone(&cache),
            materializer.clone(),
            range,
            limits.clone(),
            true,
        );
        operator.set_evaluation_time_ms(10 * HOUR);
        operator
            .prepare(&PrepareParams::default(), Arc::clone(&tracker))
            .unwrap();
        assert_eq!(expect_live_ranges, materializer.ranges().len());
        operator.after_prepare().unwrap();
        operator.series_metadata(&[], Arc::clone(&tracker)).unwrap();
        while operator.next_series().is_ok() {}
        operator.finished_reading().unwrap();
        let (mut stats, annotations) = operator.finalize().unwrap();
        stats.close();
        operator.close();
        (annotations, operator.hashed_key().to_string())
    };

    let (_, key) = run(
        QueryTimeRange::new_range(10 * MINUTE, 20 * MINUTE, MINUTE),
        1,
    );
    let (annotations, key2) = run(
        QueryTimeRange::new_range(10 * MINUTE, 30 * MINUTE, MINUTE),
        1,
    );
    assert_eq!(key, key2);

    let (warnings, _) = annotations.as_strings("the_original_expression{}", 0, 0);
    assert_eq!(2, warnings.len(), "{warnings:?}");
    let (warnings, _) = annotations.as_strings("the_original_expression{}", 1, 0);
    assert_eq!(2, warnings.len(), "{warnings:?}");
    assert_eq!("1 more warning annotations omitted", warnings[1]);

    let entry = CacheEntry::unmarshal(&cache.entries().get(&key).unwrap().value).unwrap();
    for extent in &entry.extents {
        assert!(
            (1..=2).contains(&extent.annotations.warnings.len()),
            "{:?}",
            extent.annotations
        );
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/cache_operator_test.go::TestCacheOperator_UnconsumedSeries
#[test]
fn test_cache_operator_unconsumed_series() {
    for read_metadata in [false, true] {
        for read_any in [false, true] {
            if !read_metadata && read_any {
                continue;
            }
            for cache_unconsumed in [false, true] {
                let tracker = tracker();
                let cache = Arc::new(MemoryCache::new());
                let materializer = RecordingMaterializer::new(Arc::clone(&tracker));
                let time_range = QueryTimeRange::new_range(0, 2 * MINUTE, MINUTE);
                let (mut operator, metrics) = cache_operator(
                    Arc::clone(&cache),
                    materializer.clone(),
                    time_range,
                    CacheLimits::default(),
                    cache_unconsumed,
                );
                operator.set_evaluation_time_ms(10 * HOUR);
                operator
                    .prepare(&PrepareParams::default(), Arc::clone(&tracker))
                    .unwrap();
                assert!(operator.should_write_cache_entry());
                if read_metadata {
                    assert_eq!(
                        2,
                        operator
                            .series_metadata(&[], Arc::clone(&tracker))
                            .unwrap()
                            .len()
                    );
                    if read_any {
                        operator.next_series().unwrap();
                    }
                }
                operator.finished_reading().unwrap();
                let (mut stats, _) = operator.finalize().unwrap();
                stats.close();

                if cache_unconsumed {
                    assert_eq!(1, cache.len());
                    assert_eq!(
                        vec![if read_metadata && read_any { 1 } else { 2 }],
                        metrics.unconsumed_series_observations()
                    );
                } else {
                    assert!(cache.is_empty());
                    assert!(metrics.unconsumed_series_observations().is_empty());
                    assert_eq!(
                        2 - usize::from(read_any),
                        materializer
                            .operators
                            .lock()
                            .unwrap()
                            .first()
                            .map(|operator| operator.lock().unwrap().data.len())
                            .unwrap_or(0)
                    );
                }
                operator.close();
            }
        }
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/cache_operator_test.go::TestCacheOperator_CachingUnconsumedSeries_NoInnerSeries
#[test]
fn test_cache_operator_caching_unconsumed_series_no_inner_series() {
    struct EmptyMaterializer;
    impl InstantVectorMaterializer for EmptyMaterializer {
        fn convert_node_to_instant_vector_operator(
            &mut self,
            _inner: &PlanNode,
            _time_range: QueryTimeRange,
        ) -> Result<Box<dyn InstantVectorOperator>, Error> {
            Ok(Box::new(TestOperator::new(
                Vec::new(),
                Vec::new(),
                tracker(),
            )))
        }
    }

    for read_metadata in [false, true] {
        let tracker = tracker();
        let cache = Arc::new(MemoryCache::new());
        let metrics = Arc::new(ResultsCacheMetrics::default());
        let mut operator = CacheOperator::new(
            CacheStore::new(cache.clone(), "tenant-a", 24 * HOUR),
            PlanNode::number(123.0),
            QueryTimeRange::new_range(0, 2 * MINUTE, MINUTE),
            Arc::clone(&tracker),
            PositionRange::default(),
            QueryParameters::default(),
            Arc::new(CacheLimits::default()),
            24 * HOUR,
            0,
            Arc::clone(&metrics),
            true,
        );
        operator.set_materializer(Box::new(EmptyMaterializer));
        operator.set_evaluation_time_ms(10 * HOUR);
        operator
            .prepare(&PrepareParams::default(), Arc::clone(&tracker))
            .unwrap();
        if read_metadata {
            assert!(operator
                .series_metadata(&[], Arc::clone(&tracker))
                .unwrap()
                .is_empty());
        }
        operator.finished_reading().unwrap();
        let (mut stats, _) = operator.finalize().unwrap();
        stats.close();
        assert_eq!(1, cache.len());
        let entry = CacheEntry::unmarshal(&cache.entries().values().next().unwrap().value).unwrap();
        assert_eq!(1, entry.extents.len());
        assert!(entry.extents[0].series_metadata.is_empty());
        if read_metadata {
            assert!(metrics.unconsumed_series_observations().is_empty());
        } else {
            assert_eq!(vec![0], metrics.unconsumed_series_observations());
        }
        operator.close();
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/cache_operator_test.go::TestCacheOperator_DoesNotSaveCacheEntryIfFinishedReadingNotCalled
#[test]
fn test_cache_operator_does_not_save_cache_entry_if_finished_reading_not_called() {
    let tracker = tracker();
    let cache = Arc::new(MemoryCache::new());
    let materializer = RecordingMaterializer::new(Arc::clone(&tracker));
    let (mut operator, _) = cache_operator(
        cache.clone(),
        materializer,
        QueryTimeRange::new_range(0, 2 * MINUTE, MINUTE),
        CacheLimits::default(),
        true,
    );
    operator
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    operator.after_prepare().unwrap();
    let series = operator.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    assert!(!series.is_empty());
    for _ in 0..series.len() {
        operator.next_series().unwrap();
    }
    let err = operator.finalize().unwrap_err();
    assert_eq!(
        "CacheOperator.writeCacheEntry() called (via Finalize()) before FinishedReading(), this should never happen",
        err.to_string()
    );
    assert!(cache.is_empty());
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/cache_operator_test.go::TestCacheOperator_DoesNotStoreEmptySeries
#[test]
fn test_cache_operator_does_not_store_empty_series() {
    let metadata = vec![
        SeriesMetadata {
            labels: metric("empty"),
            drop_name: false,
        },
        SeriesMetadata {
            labels: metric("with_floats"),
            drop_name: false,
        },
        SeriesMetadata {
            labels: metric("empty2"),
            drop_name: false,
        },
        SeriesMetadata {
            labels: metric("with_histograms"),
            drop_name: false,
        },
        SeriesMetadata {
            labels: metric("empty3"),
            drop_name: false,
        },
    ];
    let data = vec![
        InstantVectorSeriesData::default(),
        series_data(&[(1000, 1.0)]),
        InstantVectorSeriesData::default(),
        histogram_data(2000, 3.0),
        InstantVectorSeriesData::default(),
    ];
    let (encoded_metadata, encoded_data) =
        mimir_streamingpromql::optimize::plan::splitandcache::cache_operator::encode_for_test(
            &metadata, &data,
        );
    assert_eq!(2, encoded_metadata.len());
    assert_eq!(2, encoded_data.len());
    assert_eq!(
        metric("with_floats"),
        mimir_tsdb::labels::Labels::from_pairs(
            encoded_metadata[0]
                .labels
                .iter()
                .map(|label| (label.name.as_str(), label.value.as_str()))
        )
    );
    assert_eq!(1, encoded_data[0].floats.len());
    assert_eq!(1, encoded_data[1].histograms.len());
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/end_to_end_test.go::TestEndToEnd
#[test]
fn test_end_to_end() {
    let cache = Arc::new(MemoryCache::new());
    let tracker = tracker();
    let time_range = QueryTimeRange::new_range(0, 48 * HOUR, 4 * HOUR);
    let split_ranges = materialize_split_ranges(time_range, 24 * HOUR).unwrap();
    assert_eq!(3, split_ranges.len());

    let mut cache_operators = Vec::new();
    for range in split_ranges {
        let materializer = RecordingMaterializer::new(Arc::clone(&tracker));
        let (mut operator, _) = cache_operator(
            Arc::clone(&cache),
            materializer,
            range,
            CacheLimits::default(),
            true,
        );
        operator.set_evaluation_time_ms(10 * HOUR);
        operator.set_newest_evaluation_trace_id("trace");
        cache_operators.push(operator);
    }

    let mut operator_refs = cache_operators
        .iter_mut()
        .collect::<Vec<&mut CacheOperator>>();
    CacheOperator::prepare_cache_operators(&mut operator_refs, &PrepareParams::default(), 0)
        .unwrap();
    let mut all_metadata = Vec::new();
    for operator in &mut cache_operators {
        all_metadata.push(operator.series_metadata(&[], Arc::clone(&tracker)).unwrap());
        while let Ok(series) = operator.next_series() {
            assert!(!series.floats.is_empty() || !series.histograms.is_empty());
        }
        operator.finished_reading().unwrap();
        let (mut stats, _) = operator.finalize().unwrap();
        stats.close();
    }
    assert_eq!(3, cache.len());
    assert!(all_metadata.iter().all(|metadata| metadata.len() == 2));

    // Populate a split operator over the same ranges and confirm that the
    // per-range cache entries are prepared in one backend request.
    let mut ranges = Vec::new();
    for (idx, range) in materialize_split_ranges(time_range, 24 * HOUR)
        .unwrap()
        .into_iter()
        .enumerate()
    {
        let materializer = RecordingMaterializer::new(Arc::clone(&tracker));
        let (operator, _) = cache_operator(
            Arc::clone(&cache),
            materializer,
            range,
            CacheLimits::default(),
            true,
        );
        let mut operator = operator;
        operator.set_evaluation_time_ms(10 * HOUR);
        ranges.push(SplitRange::new_cache(operator, Arc::clone(&tracker)));
        let _ = idx;
    }
    let mut split = TimeRangeSplitOperator::new(ranges, Arc::clone(&tracker), time_range);
    split
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    let metadata = split.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    assert_eq!(2, metadata.len());
    let mut count = 0;
    while let Ok(series) = split.next_series() {
        assert!(!series.floats.is_empty() || !series.histograms.is_empty());
        count += 1;
    }
    assert_eq!(2, count);
    split.finished_reading().unwrap();
    split.close();
}

// Ensure public helper exports remain usable from integration tests.
#[test]
fn test_helper_exports() {
    assert_eq!(60_000, calculate_last_step_aligned_point(0, 60_000, 60_000));
    let _ = InstantVectorBuffer::new(
        Box::new(TestOperator::new(Vec::new(), Vec::new(), tracker())),
        0,
        tracker(),
    );
    let _ = MatrixSelector {
        matchers: Vec::new(),
        timestamp_ms: None,
        offset_ms: 0,
        range_ms: 0,
        skip_histogram_buckets: false,
        anchored: false,
        smoothed: false,
        counter_aware: false,
        anchored_resets_changes: false,
        subsets: Vec::new(),
    };
    let _ = VectorSelector {
        matchers: Vec::new(),
        timestamp_ms: None,
        offset_ms: 0,
        skip_histogram_buckets: false,
        return_sample_timestamps: false,
        return_sample_timestamps_preserve_histograms: false,
        smoothed: false,
        subsets: Vec::new(),
    };
    let _ = BinaryExpression {
        op: mimir_streamingpromql::optimize::plan::kinds::BinaryOperation::Add,
        lhs: Box::new(PlanNode::number(1.0)),
        rhs: Box::new(PlanNode::number(2.0)),
        vector_matching: None,
        hints: None,
    };
    let _ = AggregateExpression {
        op: mimir_streamingpromql::optimize::plan::kinds::AggregationOperation::Sum,
        grouping: Vec::new(),
        without: false,
        param: None,
        inner: Box::new(PlanNode::number(1.0)),
    };
    let _ = Cache {
        inner: Box::new(PlanNode::number(1.0)),
        cache_key: Vec::new(),
    };
    let _ = TimeRangeSplit {
        inner: Box::new(PlanNode::number(1.0)),
        split_interval_ms: HOUR,
        ranges: Vec::new(),
    };
    let _ = ValueType::Vector;
    let _ = Function::ABS;
    assert!(modifiers_allow_caching(
        &PlanNode::number(1.0),
        &QueryTimeRange::new_range(0, HOUR, MINUTE),
        0
    ));
}
