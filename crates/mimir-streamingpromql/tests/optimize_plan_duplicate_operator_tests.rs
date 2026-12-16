#![allow(clippy::unwrap_used)]
//! Ported from range_vector_operator_test.go.

#![allow(dead_code)]

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::range_vector_operator::{
    clone_step_data, RangeVectorDuplicationBuffer,
};
use mimir_streamingpromql::optimize::plan::model::{LabelMatcher, MatcherType};
use mimir_streamingpromql::operators::test_operator::TestRangeOperator;
use mimir_streamingpromql::types::data::{
    FPoint, HPoint, InstantVectorSeriesData, QueryTimeRange, RangeVectorStepData, SeriesMetadata,
};
use mimir_streamingpromql::types::operator::{
    Error, Operator, PrepareParams, RangeVectorOperator, SeriesOperator, EOS,
};
use mimir_streamingpromql::types::pool::{
    get_fpoint_slice, get_hpoint_slice, get_series_metadata_slice, put_fpoint_slice,
    put_hpoint_slice, put_series_metadata_slice, LabelsMemoryAccounting,
};
use mimir_streamingpromql::types::ring::{
    FPointRingBuffer, FPointRingBufferView, HPointRingBuffer, HPointRingBufferView,
};
use mimir_streamingpromql::types::stats::OperatorEvaluationStats;
use mimir_streamingpromql::types::Annotations;
use mimir_tsdb::labels::Labels;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn regex(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Regexp, value)
}

fn labels(idx: usize) -> Labels {
    Labels::from_strings(&["idx", &idx.to_string()])
}

fn metadata(series: &[Labels], tracker: &MemoryConsumptionTracker) -> Vec<SeriesMetadata> {
    let mut metadata = get_series_metadata_slice(series.len(), tracker).unwrap();
    for labels in series {
        tracker
            .increase_memory_consumption_for_labels_compat(labels)
            .unwrap();
        metadata.push(SeriesMetadata {
            labels: labels.clone(),
            drop_name: false,
        });
    }
    metadata
}

fn test_range_operator(
    series_count: usize,
    tracker: Arc<MemoryConsumptionTracker>,
) -> (TestRangeOperator, Vec<InstantVectorSeriesData>) {
    let series = (0..series_count).map(labels).collect::<Vec<_>>();
    let data = (0..series_count)
        .map(|idx| InstantVectorSeriesData {
            floats: vec![FPoint {
                t: 60_000,
                f: idx as f64,
            }],
            histograms: Vec::new(),
        })
        .collect::<Vec<_>>();
    (
        TestRangeOperator::new(
            series,
            vec![false; series_count],
            data.clone(),
            60_000,
            tracker,
        ),
        data,
    )
}

fn release_metadata(mut metadata: Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
    put_series_metadata_slice(&mut metadata, tracker);
}

fn assert_no_memory(tracker: &MemoryConsumptionTracker) {
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "{}",
        tracker.describe_current_memory_consumption()
    );
}

fn copied_floats(view: &Option<FPointRingBufferView>) -> Vec<FPoint> {
    view.as_ref()
        .map(|view| view.copy_points_untracked().unwrap())
        .unwrap_or_default()
}

fn copied_histograms(view: &Option<HPointRingBufferView>) -> Vec<HPoint> {
    view.as_ref()
        .map(|view| view.copy_points_untracked().unwrap())
        .unwrap_or_default()
}

fn assert_step_data(
    expected: &InstantVectorSeriesData,
    actual: &RangeVectorStepData,
    _tracker: &MemoryConsumptionTracker,
) {
    assert_eq!(expected.floats, copied_floats(&actual.floats));
    assert_eq!(expected.histograms, copied_histograms(&actual.histograms));
}

fn hpoint(t: i64, count: f64) -> HPoint {
    HPoint {
        t,
        h: Some(Arc::new(mimir_tsdb::chunkenc::FloatHistogram {
            count,
            ..Default::default()
        })),
    }
}

fn pooled_hpoints(values: &[(i64, f64)], tracker: &MemoryConsumptionTracker) -> Vec<HPoint> {
    let mut points = get_hpoint_slice(values.len(), tracker).unwrap();
    for (t, count) in values {
        points.push(hpoint(*t, *count));
    }
    points
}

fn pooled_fpoints(values: &[(i64, f64)], tracker: &MemoryConsumptionTracker) -> Vec<FPoint> {
    let mut points = get_fpoint_slice(values.len(), tracker).unwrap();
    for (t, f) in values {
        points.push(FPoint { t: *t, f: *f });
    }
    points
}

fn release_instant(mut data: InstantVectorSeriesData, tracker: &MemoryConsumptionTracker) {
    for point in &mut data.histograms {
        point.h = None;
    }
    put_fpoint_slice(&mut data.floats, tracker);
    put_hpoint_slice(&mut data.histograms, tracker);
}

struct OwnedFloatView {
    _buffer: Box<FPointRingBuffer>,
    view: FPointRingBufferView,
}

impl OwnedFloatView {
    fn new(points: Vec<FPoint>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        let mut buffer = Box::new(FPointRingBuffer::new(Arc::new(
            MemoryConsumptionTracker::unlimited(),
        )));
        buffer.use_points(points, &tracker).unwrap();
        let view = buffer.view_all(None);
        Self {
            _buffer: buffer,
            view,
        }
    }

    fn view(&self) -> FPointRingBufferView {
        self.view.clone()
    }
}

struct OwnedHistogramView {
    _buffer: Box<HPointRingBuffer>,
    view: HPointRingBufferView,
}

impl OwnedHistogramView {
    fn new(points: Vec<HPoint>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        let mut buffer = Box::new(HPointRingBuffer::new(Arc::new(
            MemoryConsumptionTracker::unlimited(),
        )));
        buffer.use_points(points, &tracker).unwrap();
        let view = buffer.view_all(None);
        Self {
            _buffer: buffer,
            view,
        }
    }

    fn view(&self) -> HPointRingBufferView {
        self.view.clone()
    }
}

fn step(
    floats: Option<FPointRingBufferView>,
    histograms: Option<HPointRingBufferView>,
    step_t: i64,
    range_start: i64,
    range_end: i64,
    anchored: bool,
    smoothed: bool,
) -> RangeVectorStepData {
    RangeVectorStepData {
        floats,
        histograms,
        mixed_in_extended_range: false,
        step_t,
        range_start,
        range_end,
        anchored,
        smoothed,
    }
}

#[derive(Clone)]
struct MultiStepRangeOperator {
    series: Vec<Labels>,
    steps: Vec<Vec<InstantVectorSeriesData>>,
    current_series: isize,
    next_step: usize,
    floats: Option<FPointRingBuffer>,
    histograms: Option<HPointRingBuffer>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl MultiStepRangeOperator {
    fn new(
        series: Vec<Labels>,
        steps: Vec<Vec<InstantVectorSeriesData>>,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            series,
            steps,
            current_series: -1,
            next_step: 0,
            floats: None,
            histograms: None,
            tracker,
        }
    }
}

impl Operator for MultiStepRangeOperator {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        Default::default()
    }
    fn close(&mut self) {
        if let Some(floats) = &mut self.floats {
            floats.close(&self.tracker);
        }
        if let Some(histograms) = &mut self.histograms {
            histograms.close(&self.tracker);
        }
        self.floats = None;
        self.histograms = None;
    }
    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        self.close();
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok((
            OperatorEvaluationStats::new(QueryTimeRange::new_instant(0), 0, Default::default()),
            Annotations::new(),
        ))
    }
}

impl SeriesOperator for MultiStepRangeOperator {
    fn series_metadata(
        &mut self,
        _matchers: &[mimir_streamingpromql::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Ok(metadata(&self.series, &self.tracker))
    }
}

impl RangeVectorOperator for MultiStepRangeOperator {
    fn next_series(&mut self) -> Result<(), Error> {
        if self.current_series + 1 >= self.series.len() as isize {
            return Err(EOS);
        }
        self.current_series += 1;
        self.next_step = 0;
        Ok(())
    }

    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        let series_index = self.current_series.max(0) as usize;
        let Some(step_data) = self
            .steps
            .get(series_index)
            .and_then(|steps| steps.get(self.next_step))
            .cloned()
        else {
            return Err(EOS);
        };
        let step_index = self.next_step;
        self.next_step += 1;

        if self.floats.is_none() {
            self.floats = Some(FPointRingBuffer::new(Arc::clone(&self.tracker)));
        }
        if self.histograms.is_none() {
            self.histograms = Some(HPointRingBuffer::new(Arc::clone(&self.tracker)));
        }
        let floats = self.floats.as_mut().unwrap();
        floats.reset();
        for point in step_data.floats {
            floats.append(point, &self.tracker)?;
        }
        let float_view = floats.view_all(None);
        let histograms = self.histograms.as_mut().unwrap();
        histograms.reset();
        for point in step_data.histograms {
            histograms.append(point, &self.tracker)?;
        }
        let histogram_view = histograms.view_all(None);
        let step_t = step_index as i64 * 60_000;
        Ok(step(
            Some(float_view),
            Some(histogram_view),
            step_t,
            step_t - 120_000,
            step_t,
            false,
            false,
        ))
    }
}

struct StatsRangeOperator {
    inner: TestRangeOperator,
    stats: Option<OperatorEvaluationStats>,
}

impl Operator for StatsRangeOperator {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        self.inner.expression_position()
    }
    fn close(&mut self) {
        self.inner.close();
    }
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker)
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        self.inner.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok((
            self.stats.clone().unwrap_or_else(|| {
                OperatorEvaluationStats::new(QueryTimeRange::new_instant(0), 0, Default::default())
            }),
            Annotations::new(),
        ))
    }
}

impl SeriesOperator for StatsRangeOperator {
    fn series_metadata(
        &mut self,
        matchers: &[mimir_streamingpromql::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.inner.series_metadata(matchers, tracker)
    }
}

impl RangeVectorOperator for StatsRangeOperator {
    fn next_series(&mut self) -> Result<(), Error> {
        self.inner.next_series()
    }
    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        self.inner.next_step_samples()
    }
}

struct FailingRangeOperator {
    series: Vec<SeriesMetadata>,
    return_error_at_series_idx: usize,
    series_read: usize,
    have_read_current_step_samples: bool,
    tracker: Arc<MemoryConsumptionTracker>,
    floats: Option<FPointRingBuffer>,
    histograms: Option<HPointRingBuffer>,
}

impl Operator for FailingRangeOperator {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        Default::default()
    }
    fn close(&mut self) {
        if let Some(floats) = &mut self.floats {
            floats.close(&self.tracker);
        }
        if let Some(histograms) = &mut self.histograms {
            histograms.close(&self.tracker);
        }
        self.floats = None;
        self.histograms = None;
    }
    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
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
        Err("not implemented".into())
    }
}

impl SeriesOperator for FailingRangeOperator {
    fn series_metadata(
        &mut self,
        _matchers: &[mimir_streamingpromql::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Ok(metadata(
            &self
                .series
                .iter()
                .map(|metadata| metadata.labels.clone())
                .collect::<Vec<_>>(),
            &self.tracker,
        ))
    }
}

impl RangeVectorOperator for FailingRangeOperator {
    fn next_series(&mut self) -> Result<(), Error> {
        self.series_read += 1;
        self.have_read_current_step_samples = false;
        Ok(())
    }
    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        if self.series_read > self.return_error_at_series_idx {
            return Err("something went wrong reading data".into());
        }
        if self.have_read_current_step_samples {
            return Err(EOS);
        }
        self.have_read_current_step_samples = true;
        if self.floats.is_none() {
            self.floats = Some(FPointRingBuffer::new(Arc::clone(&self.tracker)));
            self.floats
                .as_mut()
                .unwrap()
                .append(FPoint { t: 1000, f: 1234.0 }, &self.tracker)?;
        }
        if self.histograms.is_none() {
            self.histograms = Some(HPointRingBuffer::new(Arc::clone(&self.tracker)));
            self.histograms
                .as_mut()
                .unwrap()
                .append(hpoint(1000, 100.0), &self.tracker)?;
        }
        let floats = self.floats.as_mut().unwrap().view_all(None);
        let histograms = self.histograms.as_mut().unwrap().view_all(None);
        Ok(step(
            Some(floats),
            Some(histograms),
            1000,
            0,
            1000,
            false,
            false,
        ))
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_CloneStepDataStructure
#[test]
fn test_range_vector_operator_clone_step_data_structure() {
    let tracker = tracker();
    let floats = OwnedFloatView::new(vec![FPoint { t: 10, f: 30.3 }], Arc::clone(&tracker));
    let histograms = OwnedHistogramView::new(vec![hpoint(0, 10.0)], Arc::clone(&tracker));
    let mut data = step(
        Some(floats.view()),
        Some(histograms.view()),
        11,
        22,
        33,
        true,
        true,
    );
    data.mixed_in_extended_range = true;
    let cloned = clone_step_data(&data, &tracker).unwrap();
    assert_eq!(data.step_t, cloned.step_data.step_t);
    assert_eq!(data.range_start, cloned.step_data.range_start);
    assert_eq!(data.range_end, cloned.step_data.range_end);
    assert_eq!(data.anchored, cloned.step_data.anchored);
    assert_eq!(data.smoothed, cloned.step_data.smoothed);
    assert_eq!(
        data.mixed_in_extended_range,
        cloned.step_data.mixed_in_extended_range
    );
    assert_eq!(
        copied_floats(&data.floats),
        copied_floats(&cloned.step_data.floats)
    );
    assert_eq!(
        copied_histograms(&data.histograms),
        copied_histograms(&cloned.step_data.histograms)
    );
    let mut cloned = cloned;
    cloned.close(&tracker);
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Cloning_SmoothedAnchored
#[test]
fn test_range_vector_operator_cloning_smoothed_anchored() {
    for (anchored, smoothed) in [(true, false), (false, true), (false, false)] {
        let tracker = tracker();
        let floats = OwnedFloatView::new(Vec::new(), Arc::clone(&tracker));
        let histograms = OwnedHistogramView::new(Vec::new(), Arc::clone(&tracker));
        let data = step(
            Some(floats.view()),
            Some(histograms.view()),
            0,
            0,
            0,
            anchored,
            smoothed,
        );
        let mut cloned = clone_step_data(&data, &tracker).unwrap();
        assert_eq!(smoothed, cloned.step_data.smoothed);
        assert_eq!(anchored, cloned.step_data.anchored);
        cloned.close(&tracker);
        assert_no_memory(&tracker);
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Cloning
#[test]
fn test_range_vector_operator_cloning() {
    let tracker = tracker();
    let series = vec![Labels::from_strings(&["__name__", "test_series"])];
    let data = InstantVectorSeriesData {
        floats: vec![FPoint { t: 1, f: 1.0 }, FPoint { t: 2, f: 2.0 }],
        histograms: vec![hpoint(3, 3.0), hpoint(4, 4.0)],
    };
    let inner = TestRangeOperator::new(
        series,
        vec![false],
        vec![data.clone()],
        60_000,
        Arc::clone(&tracker),
    );
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    let metadata1 = consumer1.series_metadata(&[]).unwrap();
    let metadata2 = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(metadata1, metadata2);
    assert_ne!(metadata1.as_ptr(), metadata2.as_ptr());
    release_metadata(metadata1, &tracker);
    release_metadata(metadata2, &tracker);

    consumer1.next_series().unwrap();
    let d1 = consumer1.next_step_samples().unwrap();
    consumer2.next_series().unwrap();
    let d2 = consumer2.next_step_samples().unwrap();
    assert_step_data(&data, &d1, &tracker);
    assert_step_data(&data, &d2, &tracker);
    assert_eq!(copied_floats(&d1.floats), copied_floats(&d2.floats));
    assert_eq!(
        copied_histograms(&d1.histograms),
        copied_histograms(&d2.histograms)
    );
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_ClosingAfterFirstReadFails
#[test]
fn test_range_vector_operator_closing_after_first_read_fails() {
    let tracker = tracker();
    let series = vec![SeriesMetadata {
        labels: Labels::from_strings(&["__name__", "test_series"]),
        drop_name: false,
    }];
    let inner = FailingRangeOperator {
        series,
        return_error_at_series_idx: 0,
        series_read: 0,
        have_read_current_step_samples: false,
        tracker: Arc::clone(&tracker),
        floats: None,
        histograms: None,
    };
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    consumer1.next_series().unwrap();
    let error = consumer1.next_step_samples().unwrap_err();
    assert_eq!("something went wrong reading data", error.to_string());
    consumer2.close();
    consumer1.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_ClosingAfterSubsequentReadFails
#[test]
fn test_range_vector_operator_closing_after_subsequent_read_fails() {
    let tracker = tracker();
    let series = vec![
        SeriesMetadata {
            labels: Labels::from_strings(&["__name__", "test_series_1"]),
            drop_name: false,
        },
        SeriesMetadata {
            labels: Labels::from_strings(&["__name__", "test_series_2"]),
            drop_name: false,
        },
    ];
    let inner = FailingRangeOperator {
        series,
        return_error_at_series_idx: 1,
        series_read: 0,
        have_read_current_step_samples: false,
        tracker: Arc::clone(&tracker),
        floats: None,
        histograms: None,
    };
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_eq!(
        FPoint { t: 1000, f: 1234.0 },
        d.floats.as_ref().unwrap().first()
    );
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_eq!(
        FPoint { t: 1000, f: 1234.0 },
        d.floats.as_ref().unwrap().first()
    );
    consumer1.next_series().unwrap();
    let error = consumer1.next_step_samples().unwrap_err();
    assert_eq!("something went wrong reading data", error.to_string());
    consumer2.close();
    consumer1.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Finalize
#[test]
fn test_range_vector_operator_finalize() {
    let tracker = tracker();
    let time_range = QueryTimeRange::new_instant(0);
    let mut stats = OperatorEvaluationStats::new(time_range, 1, Default::default());
    for idx in 0..3 {
        stats
            .track_sample_for_instant_vector_selector(0, 1, &[idx == 2], 1)
            .unwrap();
    }
    let series = vec![
        Labels::from_strings(&["__name__", "metric", "env", "prod", "idx", "0"]),
        Labels::from_strings(&["__name__", "metric", "env", "prod", "idx", "1"]),
        Labels::from_strings(&["__name__", "metric", "env", "test", "idx", "2"]),
    ];
    let data = (1..=3)
        .map(|idx| InstantVectorSeriesData {
            floats: vec![FPoint {
                t: 60_000,
                f: idx as f64,
            }],
            histograms: Vec::new(),
        })
        .collect();
    let inner = StatsRangeOperator {
        inner: TestRangeOperator::new(series, vec![false; 3], data, 60_000, Arc::clone(&tracker)),
        stats: Some(stats),
    };
    let buffer =
        RangeVectorDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker), time_range);
    let mut consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(
        vec![LabelMatcher::new("env", MatcherType::Equal, "test")],
        0,
    );
    consumer1
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    consumer2
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    for idx in 0..3 {
        consumer1.next_series().unwrap();
        let data = consumer1.next_step_samples().unwrap();
        assert_eq!(
            vec![FPoint {
                t: 60_000,
                f: (idx + 1) as f64
            }],
            copied_floats(&data.floats)
        );
    }
    let metadata = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(1, metadata.len());
    release_metadata(metadata, &tracker);
    consumer2.next_series().unwrap();
    let data = consumer2.next_step_samples().unwrap();
    assert_eq!(
        vec![FPoint { t: 60_000, f: 3.0 }],
        copied_floats(&data.floats)
    );

    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    let mut stats1 = consumer1.finalize().unwrap().0;
    let samples1 = stats1.finalize_and_compute_prometheus_stats().0;
    assert!(!stats1.has_subsets());
    assert_eq!(3, samples1.total_samples);
    assert_eq!(vec![3], samples1.total_samples_per_step);
    assert_eq!(3, samples1.samples_read);
    assert_eq!(vec![3], samples1.samples_read_per_step);
    stats1.close();
    let mut stats2 = consumer2.finalize().unwrap().0;
    let samples2 = stats2.finalize_and_compute_prometheus_stats().0;
    assert!(!stats2.has_subsets());
    assert_eq!(1, samples2.total_samples);
    assert_eq!(vec![1], samples2.total_samples_per_step);
    assert_eq!(1, samples2.samples_read);
    assert_eq!(vec![1], samples2.samples_read_per_step);
    stats2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_RangeQuery
#[test]
fn test_range_vector_operator_range_query() {
    let tracker = tracker();
    let series = vec![labels(0), labels(1), labels(2)];
    let mut steps = Vec::new();
    for idx in 0..3 {
        let base = 10.0 * (idx + 1) as f64;
        steps.push(vec![
            InstantVectorSeriesData {
                floats: vec![FPoint { t: 0, f: base }],
                histograms: Vec::new(),
            },
            InstantVectorSeriesData {
                floats: vec![
                    FPoint { t: 0, f: base },
                    FPoint {
                        t: 30_000,
                        f: base + 0.5,
                    },
                    FPoint {
                        t: 60_000,
                        f: base + 1.0,
                    },
                ],
                histograms: Vec::new(),
            },
            InstantVectorSeriesData {
                floats: vec![
                    FPoint {
                        t: 30_000,
                        f: base + 0.5,
                    },
                    FPoint {
                        t: 60_000,
                        f: base + 1.0,
                    },
                    FPoint {
                        t: 90_000,
                        f: base + 1.5,
                    },
                    FPoint {
                        t: 120_000,
                        f: base + 2.0,
                    },
                ],
                histograms: Vec::new(),
            },
        ]);
    }
    let inner = MultiStepRangeOperator::new(series.clone(), steps, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_range(0, 120_000, 60_000),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    release_metadata(consumer2.series_metadata(&[]).unwrap(), &tracker);

    consumer1.next_series().unwrap();
    for (step_idx, expected) in [
        vec![FPoint { t: 0, f: 10.0 }],
        vec![
            FPoint { t: 0, f: 10.0 },
            FPoint { t: 30_000, f: 10.5 },
            FPoint { t: 60_000, f: 11.0 },
        ],
        vec![
            FPoint { t: 30_000, f: 10.5 },
            FPoint { t: 60_000, f: 11.0 },
            FPoint { t: 90_000, f: 11.5 },
            FPoint {
                t: 120_000,
                f: 12.0,
            },
        ],
    ]
    .into_iter()
    .enumerate()
    {
        let d = consumer1.next_step_samples().unwrap();
        assert_eq!(expected, copied_floats(&d.floats));
        assert_eq!(step_idx + 1, buffer.buffer_size());
    }
    assert!(consumer1.next_step_samples().is_err());

    consumer1.next_series().unwrap();
    for step_idx in 0..3 {
        let d = consumer1.next_step_samples().unwrap();
        assert!(!copied_floats(&d.floats).is_empty());
        assert_eq!(step_idx + 4, buffer.buffer_size());
    }
    assert!(consumer1.next_step_samples().is_err());

    consumer2.next_series().unwrap();
    for (step_idx, expected) in [
        vec![FPoint { t: 0, f: 10.0 }],
        vec![
            FPoint { t: 0, f: 10.0 },
            FPoint { t: 30_000, f: 10.5 },
            FPoint { t: 60_000, f: 11.0 },
        ],
        vec![
            FPoint { t: 30_000, f: 10.5 },
            FPoint { t: 60_000, f: 11.0 },
            FPoint { t: 90_000, f: 11.5 },
            FPoint {
                t: 120_000,
                f: 12.0,
            },
        ],
    ]
    .into_iter()
    .enumerate()
    {
        let d = consumer2.next_step_samples().unwrap();
        assert_eq!(expected, copied_floats(&d.floats));
        assert_eq!(6 - step_idx, buffer.buffer_size());
    }
    assert!(consumer2.next_step_samples().is_err());
    consumer2.next_series().unwrap();
    assert_eq!(3, buffer.buffer_size());
    consumer2.finished_reading().unwrap();
    consumer2.close();

    consumer1.next_series().unwrap();
    assert_eq!(0, buffer.buffer_size());
    for _ in 0..3 {
        let d = consumer1.next_step_samples().unwrap();
        assert!(!copied_floats(&d.floats).is_empty());
        assert_eq!(0, buffer.buffer_size());
    }
    assert!(consumer1.next_step_samples().is_err());
    consumer1.finished_reading().unwrap();
    consumer1.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Buffering_NoFiltering_OverlappingRanges
#[test]
fn test_range_vector_operator_buffering_no_filtering_overlapping_ranges() {
    let tracker = tracker();
    let series = (0..5).map(labels).collect::<Vec<_>>();
    let mut steps = Vec::new();
    for idx in 0..5 {
        let base = (idx + 1) as f64;
        let mut series_steps = Vec::new();
        for step_idx in 0..46 {
            let start = (step_idx as i64 - 5).max(0);
            let end = step_idx as i64;
            let floats = (start..=end)
                .map(|point_idx| FPoint {
                    t: point_idx * 60_000,
                    f: base * (point_idx + 1) as f64,
                })
                .collect();
            let histograms = (start..=end)
                .map(|point_idx| hpoint(point_idx * 60_000, base))
                .collect();
            series_steps.push(InstantVectorSeriesData { floats, histograms });
        }
        steps.push(series_steps);
    }
    let inner = MultiStepRangeOperator::new(series, steps, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_range(0, 45 * 60_000, 60_000),
    );
    let mut consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer1
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    consumer2
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    consumer1.after_prepare().unwrap();
    consumer2.after_prepare().unwrap();
    let metadata1 = consumer1.series_metadata(&[]).unwrap();
    let metadata2 = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(5, metadata1.len());
    assert_eq!(metadata1, metadata2);
    release_metadata(metadata1, &tracker);
    release_metadata(metadata2, &tracker);

    let mut consumer1_floats = Vec::new();
    let mut consumer1_histograms = Vec::new();
    let mut consumer2_floats = Vec::new();
    let mut consumer2_histograms = Vec::new();
    for consumer_idx in 0..2 {
        for _ in 0..5 {
            let consumer = if consumer_idx == 0 {
                &mut consumer1
            } else {
                &mut consumer2
            };
            if consumer.next_series().is_err() {
                break;
            }
            loop {
                match consumer.next_step_samples() {
                    Ok(data) => {
                        if consumer_idx == 0 {
                            consumer1_floats.push(copied_floats(&data.floats));
                            consumer1_histograms.push(copied_histograms(&data.histograms));
                        } else {
                            consumer2_floats.push(copied_floats(&data.floats));
                            consumer2_histograms.push(copied_histograms(&data.histograms));
                        }
                    }
                    Err(error) if error.is_eos() => break,
                    Err(error) => panic!("{error}"),
                }
            }
        }
    }
    assert_eq!(46 * 5, consumer1_floats.len());
    assert_eq!(consumer1_floats, consumer2_floats);
    assert_eq!(consumer1_histograms, consumer2_histograms);
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    let mut stats1 = consumer1.finalize().unwrap().0;
    stats1.close();
    let mut stats2 = consumer2.finalize().unwrap().0;
    stats2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}
