//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/test_operator.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::{Labels, METRIC_NAME};

use crate::types::pool::LabelsMemoryAccounting;
use crate::types::{
    pool::get_series_metadata_slice, Annotations, Error, FPointRingBuffer, HPointRingBuffer,
    InstantVectorOperator, InstantVectorSeriesData, Matcher, Operator, OperatorEvaluationStats,
    PrepareParams, RangeVectorOperator, RangeVectorStepData, SeriesMetadata, SeriesOperator, EOS,
};

use super::operator_util::put_instant_vector_series_data;

#[derive(Clone)]
pub struct TestOperator {
    pub series: Vec<Labels>,
    pub drop_name: Vec<bool>,
    pub data: Vec<InstantVectorSeriesData>,
    pub evaluation_stats: Option<OperatorEvaluationStats>,
    pub annotations: Annotations,
    pub series_metadata_called: bool,
    pub prepared: bool,
    pub after_prepare_called: bool,
    pub finished_reading_called: bool,
    pub closed: bool,
    pub position: PositionRange,
    pub tracker: Arc<MemoryConsumptionTracker>,
    pub matchers_provided: Vec<Matcher>,
}

impl std::fmt::Debug for TestOperator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestOperator")
            .field("series", &self.series)
            .field("series_metadata_called", &self.series_metadata_called)
            .field("closed", &self.closed)
            .finish()
    }
}

impl TestOperator {
    pub fn new(
        series: Vec<Labels>,
        data: Vec<InstantVectorSeriesData>,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            series,
            drop_name: Vec::new(),
            data,
            evaluation_stats: None,
            annotations: Annotations::new(),
            series_metadata_called: false,
            prepared: false,
            after_prepare_called: false,
            finished_reading_called: false,
            closed: false,
            position: PositionRange::default(),
            tracker,
            matchers_provided: Vec::new(),
        }
    }

    pub fn matches(labels: &Labels, matchers: &[mimir_tsdb::matcher::LabelMatcher]) -> bool {
        matchers
            .iter()
            .all(|matcher| matcher.matches(labels.get(&matcher.name)))
    }

    pub fn release_unread_data(&mut self) {
        for data in self.data.drain(..) {
            put_instant_vector_series_data(data, &self.tracker);
        }
    }
}

fn build_metadata(
    series: &[Labels],
    drop_name: &[bool],
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<SeriesMetadata>, Error> {
    if series.is_empty() {
        return Ok(Vec::new());
    }
    let mut metadata = get_series_metadata_slice(series.len(), tracker)?;
    for (idx, labels) in series.iter().enumerate() {
        tracker.increase_memory_consumption_for_labels_compat(labels)?;
        metadata.push(SeriesMetadata {
            labels: labels.clone(),
            drop_name: drop_name.get(idx).copied().unwrap_or(false),
        });
    }
    Ok(metadata)
}

impl Operator for TestOperator {
    fn expression_position(&self) -> PositionRange {
        self.position
    }
    fn close(&mut self) {
        self.closed = true;
    }
    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.prepared = true;
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        self.after_prepare_called = true;
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        self.finished_reading_called = true;
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok((
            self.evaluation_stats.clone().unwrap_or_else(|| {
                OperatorEvaluationStats::new(
                    crate::types::QueryTimeRange::new_instant(0),
                    0,
                    mimir_proto::statspb::SafeStats::new(),
                )
            }),
            self.annotations.clone(),
        ))
    }
}

impl SeriesOperator for TestOperator {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if self.series_metadata_called {
            return Err("cannot call SeriesMetadata on an operator twice".into());
        }
        self.series_metadata_called = true;
        self.matchers_provided = matchers.to_vec();

        if self.series.is_empty() {
            return Ok(Vec::new());
        }

        if !matchers.is_empty() {
            let prom_matchers: Result<Vec<_>, _> = matchers
                .iter()
                .map(|matcher| matcher.to_prometheus_type())
                .collect();
            let prom_matchers = prom_matchers.map_err(|error| Error::from(error.to_string()))?;
            let mut idx = 0;
            while idx < self.series.len() {
                if Self::matches(&self.series[idx], &prom_matchers) {
                    idx += 1;
                } else {
                    self.series.remove(idx);
                    if idx < self.data.len() {
                        let removed = self.data.remove(idx);
                        put_instant_vector_series_data(removed, &tracker);
                    }
                }
            }
        }

        build_metadata(&self.series, &self.drop_name, &tracker)
    }
}

impl InstantVectorOperator for TestOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.data.is_empty() {
            return Err(EOS);
        }
        Ok(self.data.remove(0))
    }
}

#[derive(Debug)]
pub struct TestRangeOperator {
    pub series: Vec<Labels>,
    pub drop_name: Vec<bool>,
    pub current_series_index: isize,
    pub data: Vec<InstantVectorSeriesData>,
    pub step_range_ms: i64,
    pub have_read_current_step_samples: bool,
    pub floats: Option<FPointRingBuffer>,
    pub floats_view: Option<crate::types::FPointRingBufferView>,
    pub histograms: Option<HPointRingBuffer>,
    pub histograms_view: Option<crate::types::HPointRingBufferView>,
    pub finished_reading_called: bool,
    pub closed: bool,
    pub matchers_provided: Vec<Matcher>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl TestRangeOperator {
    pub fn new(
        series: Vec<Labels>,
        drop_name: Vec<bool>,
        data: Vec<InstantVectorSeriesData>,
        step_range_ms: i64,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            series,
            drop_name,
            current_series_index: -1,
            data,
            step_range_ms,
            have_read_current_step_samples: false,
            floats: None,
            floats_view: None,
            histograms: None,
            histograms_view: None,
            finished_reading_called: false,
            closed: false,
            matchers_provided: Vec::new(),
            tracker,
        }
    }
}

impl Operator for TestRangeOperator {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }
    fn close(&mut self) {
        self.closed = true;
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
        self.finished_reading_called = true;
        if let Some(floats) = &mut self.floats {
            floats.close(&self.tracker);
        }
        if let Some(histograms) = &mut self.histograms {
            histograms.close(&self.tracker);
        }
        self.floats = None;
        self.floats_view = None;
        self.histograms = None;
        self.histograms_view = None;
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Err("not implemented".into())
    }
}

impl SeriesOperator for TestRangeOperator {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.matchers_provided = matchers.to_vec();
        build_metadata(&self.series, &self.drop_name, &tracker)
    }
}

impl RangeVectorOperator for TestRangeOperator {
    fn next_series(&mut self) -> Result<(), Error> {
        if self.current_series_index + 1 >= self.series.len() as isize {
            return Err(EOS);
        }
        self.have_read_current_step_samples = false;
        self.current_series_index += 1;
        Ok(())
    }

    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        if self.have_read_current_step_samples {
            return Err(EOS);
        }
        self.have_read_current_step_samples = true;

        if self.floats.is_none() {
            self.floats = Some(FPointRingBuffer::new(Arc::clone(&self.tracker)));
        }
        if self.histograms.is_none() {
            self.histograms = Some(HPointRingBuffer::new(Arc::clone(&self.tracker)));
        }

        let data = self
            .data
            .get(self.current_series_index.max(0) as usize)
            .cloned()
            .unwrap_or_default();
        let end_t = self.step_range_ms;
        self.floats_view = None;
        self.histograms_view = None;
        let floats = self
            .floats
            .as_mut()
            .ok_or_else(|| Error::from("missing float buffer"))?;
        floats.reset();
        for point in data.floats {
            floats.append(point, &self.tracker)?;
        }
        floats.discard_points_at_or_before(0);
        self.floats_view =
            Some(floats.view_until_searching_backwards(end_t, self.floats_view.take()));

        let histograms = self
            .histograms
            .as_mut()
            .ok_or_else(|| Error::from("missing histogram buffer"))?;
        histograms.reset();
        for point in data.histograms {
            histograms.append(point, &self.tracker)?;
        }
        histograms.discard_points_at_or_before(0);
        self.histograms_view =
            Some(histograms.view_until_searching_backwards(end_t, self.histograms_view.take()));

        Ok(RangeVectorStepData {
            floats: self.floats_view.clone(),
            histograms: self.histograms_view.clone(),
            mixed_in_extended_range: false,
            step_t: end_t,
            range_start: 0,
            range_end: end_t,
            anchored: false,
            smoothed: false,
        })
    }
}

pub const TEST_METRIC_NAME_LABEL: &str = METRIC_NAME;
