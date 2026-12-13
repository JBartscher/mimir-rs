use std::sync::{Arc, Mutex};

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::{
    Annotations, FPoint, InstantVectorOperator, InstantVectorSeriesData, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, ScalarData, SeriesMetadata,
    SeriesOperator, EOS,
};
use mimir_tsdb::labels::Labels;

pub fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

pub fn labels(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

pub fn metadata(labels: &[Labels]) -> Vec<SeriesMetadata> {
    labels
        .iter()
        .map(|labels| SeriesMetadata {
            labels: labels.clone(),
            drop_name: false,
        })
        .collect()
}

pub fn pooled_data(
    points: &[(i64, f64)],
    tracker: &MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut floats = mimir_streamingpromql::types::pool::get_fpoint_slice(points.len(), tracker)
        .expect("float points");
    floats.extend(points.iter().map(|(t, f)| FPoint::new(*t, *f)));
    InstantVectorSeriesData {
        floats,
        histograms: Vec::new(),
    }
}

pub fn pooled_histogram_data(
    t: i64,
    count: f64,
    sum: f64,
    tracker: &MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut histograms =
        mimir_streamingpromql::types::pool::get_hpoint_slice(1, tracker).expect("histogram points");
    histograms.push(mimir_streamingpromql::types::HPoint::new(
        t,
        Some(Arc::new(mimir_tsdb::chunkenc::FloatHistogram {
            count,
            sum,
            ..Default::default()
        })),
    ));
    InstantVectorSeriesData {
        floats: Vec::new(),
        histograms,
    }
}

pub fn instant_range(at_ms: i64) -> QueryTimeRange {
    QueryTimeRange::new_instant(at_ms)
}

pub fn range(start_ms: i64, end_ms: i64, step_ms: i64) -> QueryTimeRange {
    QueryTimeRange::new_range(start_ms, end_ms, step_ms)
}

pub fn metadata_labels(series: &[SeriesMetadata]) -> Vec<Labels> {
    series.iter().map(|s| s.labels.clone()).collect()
}

pub fn assert_metadata_labels(expected: &[Labels], actual: &[SeriesMetadata]) {
    assert_eq!(expected, metadata_labels(actual));
}

pub fn release_metadata(mut metadata: Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
    mimir_streamingpromql::types::pool::put_series_metadata_slice(&mut metadata, tracker);
}

pub fn release_data(data: InstantVectorSeriesData, tracker: &MemoryConsumptionTracker) {
    let mut floats = data.floats;
    let mut histograms = data.histograms;
    mimir_streamingpromql::types::pool::put_fpoint_slice(&mut floats, tracker);
    mimir_streamingpromql::types::pool::put_hpoint_slice(&mut histograms, tracker);
}

#[derive(Clone, Debug, Default)]
pub struct Observed {
    pub matchers: Vec<mimir_streamingpromql::types::Matcher>,
    pub metadata_calls: usize,
    pub finished_reading: bool,
    pub closed: bool,
    pub prepared: bool,
    pub after_prepare: bool,
}

#[derive(Clone)]
pub struct RecordingOperator {
    inner: TestOperator,
    pub observed: Arc<Mutex<Observed>>,
}

impl RecordingOperator {
    pub fn new(inner: TestOperator) -> Self {
        Self {
            inner,
            observed: Arc::new(Mutex::new(Observed::default())),
        }
    }

    pub fn with_data(labels: Vec<Labels>, data: Vec<InstantVectorSeriesData>) -> Self {
        let tracker = labels
            .first()
            .map(|_| Arc::new(MemoryConsumptionTracker::unlimited()))
            .unwrap_or_else(|| Arc::new(MemoryConsumptionTracker::unlimited()));
        Self::new(TestOperator::new(labels, data, tracker))
    }

    pub fn observed_handle(&self) -> Arc<Mutex<Observed>> {
        Arc::clone(&self.observed)
    }

    pub fn observed(&self) -> Observed {
        self.observed.lock().map(|o| o.clone()).unwrap_or_default()
    }
}

impl Operator for RecordingOperator {
    fn expression_position(&self) -> PositionRange {
        self.inner.expression_position()
    }

    fn close(&mut self) {
        if let Ok(mut observed) = self.observed.lock() {
            observed.closed = true;
        }
        self.inner.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), mimir_streamingpromql::types::Error> {
        if let Ok(mut observed) = self.observed.lock() {
            observed.prepared = true;
        }
        self.inner.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), mimir_streamingpromql::types::Error> {
        if let Ok(mut observed) = self.observed.lock() {
            observed.after_prepare = true;
        }
        self.inner.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), mimir_streamingpromql::types::Error> {
        if let Ok(mut observed) = self.observed.lock() {
            observed.finished_reading = true;
        }
        self.inner.finished_reading()
    }

    fn finalize(
        &mut self,
    ) -> Result<(OperatorEvaluationStats, Annotations), mimir_streamingpromql::types::Error> {
        self.inner.finalize()
    }
}

impl SeriesOperator for RecordingOperator {
    fn series_metadata(
        &mut self,
        matchers: &[mimir_streamingpromql::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, mimir_streamingpromql::types::Error> {
        if let Ok(mut observed) = self.observed.lock() {
            observed.matchers = matchers.to_vec();
            observed.metadata_calls += 1;
        }
        self.inner.series_metadata(matchers, tracker)
    }
}

impl InstantVectorOperator for RecordingOperator {
    fn next_series(
        &mut self,
    ) -> Result<InstantVectorSeriesData, mimir_streamingpromql::types::Error> {
        self.inner.next_series()
    }
}

pub fn scalar_operator(
    value: f64,
    time_range: QueryTimeRange,
    tracker: Arc<MemoryConsumptionTracker>,
) -> mimir_streamingpromql::operators::scalars::ScalarConstant {
    mimir_streamingpromql::operators::scalars::ScalarConstant::new(
        value,
        time_range,
        tracker,
        PositionRange::default(),
    )
}

pub fn scalar_values(
    op: &mut dyn mimir_streamingpromql::types::ScalarOperator,
) -> Result<ScalarData, mimir_streamingpromql::types::Error> {
    op.get_values()
}

pub fn eos() -> mimir_streamingpromql::types::Error {
    EOS
}
