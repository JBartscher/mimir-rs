//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/subquery.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::CounterResetHint;

use crate::types::{
    Annotations, Error, FPointRingBuffer, HPointRingBuffer, InstantVectorOperator, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, RangeVectorOperator,
    RangeVectorStepData, SeriesMetadata, SeriesOperator,
};

pub struct Subquery {
    inner: Box<dyn InstantVectorOperator>,
    pub parent_query_time_range: QueryTimeRange,
    pub subquery_time_range: QueryTimeRange,
    pub subquery_timestamp: Option<i64>,
    pub subquery_offset_ms: i64,
    expression_position: PositionRange,
    next_step_t: i64,
    range_milliseconds: i64,
    floats: FPointRingBuffer,
    histograms: HPointRingBuffer,
    step_data: RangeVectorStepData,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl Subquery {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        parent_query_time_range: QueryTimeRange,
        subquery_time_range: QueryTimeRange,
        subquery_timestamp: Option<i64>,
        subquery_offset_ms: i64,
        subquery_range_ms: i64,
        expression_position: PositionRange,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Self, Error> {
        Ok(Self {
            inner,
            parent_query_time_range,
            subquery_time_range,
            subquery_timestamp,
            subquery_offset_ms,
            expression_position,
            next_step_t: 0,
            range_milliseconds: subquery_range_ms,
            floats: FPointRingBuffer::new(Arc::clone(&tracker)),
            histograms: HPointRingBuffer::new(Arc::clone(&tracker)),
            step_data: RangeVectorStepData {
                floats: None,
                histograms: None,
                mixed_in_extended_range: false,
                step_t: 0,
                range_start: 0,
                range_end: 0,
                anchored: false,
                smoothed: false,
            },
            tracker,
        })
    }
}

impl Operator for Subquery {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }
    fn close(&mut self) {
        self.floats.close(&self.tracker);
        self.histograms.close(&self.tracker);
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
        self.histograms.close(&self.tracker);
        self.floats.close(&self.tracker);
        self.inner.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let (mut inner, annotations) = self.inner.finalize()?;
        let stats = inner.compute_for_subquery(
            self.parent_query_time_range,
            self.range_milliseconds,
            self.subquery_timestamp,
            self.subquery_offset_ms,
        )?;
        inner.close();
        Ok((stats, annotations))
    }
}

impl SeriesOperator for Subquery {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if self.subquery_time_range.step_count == 0 {
            return Ok(Vec::new());
        }
        self.inner.series_metadata(matchers, tracker)
    }
}

impl RangeVectorOperator for Subquery {
    fn next_series(&mut self) -> Result<(), Error> {
        self.floats.release(&self.tracker);
        self.histograms.release(&self.tracker);

        let mut data = self.inner.next_series()?;
        self.next_step_t = self.parent_query_time_range.start_t;
        let mut floats = std::mem::take(&mut data.floats);
        if !crate::types::pool::is_power_of_two(floats.capacity()) {
            let mut resized = crate::types::pool::get_fpoint_slice(floats.len(), &self.tracker)?;
            resized.extend_from_slice(&floats);
            crate::types::pool::put_fpoint_slice(&mut floats, &self.tracker);
            floats = resized;
        }
        self.floats.use_points(floats, &self.tracker)?;

        let mut histograms = std::mem::take(&mut data.histograms);
        for point in &mut histograms {
            if let Some(histogram) = &mut point.h {
                let hint = histogram.counter_reset_hint;
                if hint == CounterResetHint::NotCounterReset
                    || hint == CounterResetHint::CounterReset
                {
                    Arc::make_mut(histogram).counter_reset_hint =
                        CounterResetHint::UnknownCounterReset;
                }
            }
        }
        if !crate::types::pool::is_power_of_two(histograms.capacity()) {
            let mut resized =
                crate::types::pool::get_hpoint_slice(histograms.len(), &self.tracker)?;
            resized.append(&mut histograms);
            crate::types::pool::put_hpoint_slice(&mut histograms, &self.tracker);
            histograms = resized;
        }
        self.histograms.use_points(histograms, &self.tracker)?;
        Ok(())
    }

    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        if self.next_step_t > self.parent_query_time_range.end_t {
            return Err(crate::types::EOS);
        }

        self.step_data.floats = None;
        self.step_data.histograms = None;
        self.step_data.step_t = self.next_step_t;
        let mut range_end = self.next_step_t;
        self.next_step_t += self.parent_query_time_range.interval_milliseconds;

        if let Some(timestamp) = self.subquery_timestamp {
            range_end = timestamp;
        }
        range_end -= self.subquery_offset_ms;
        let range_start = range_end - self.range_milliseconds;

        self.floats.discard_points_at_or_before(range_start);
        self.histograms.discard_points_at_or_before(range_start);
        self.step_data.floats = Some(
            self.floats
                .view_until_searching_forwards(range_end, self.step_data.floats.take()),
        );
        self.step_data.histograms = Some(
            self.histograms
                .view_until_searching_forwards(range_end, self.step_data.histograms.take()),
        );
        self.step_data.range_start = range_start;
        self.step_data.range_end = range_end;
        Ok(self.step_data.clone())
    }
}
