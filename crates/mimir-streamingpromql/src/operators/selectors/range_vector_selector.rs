//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/selectors/range_vector_selector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    Annotations, Error, FPoint, FPointRingBuffer, HPoint, HPointRingBuffer, Operator,
    OperatorEvaluationStats, PrepareParams, RangeVectorOperator, RangeVectorStepData,
    SeriesMetadata, SeriesOperator, EOS,
};

use super::extend_range_vector::{ExtendedPointsMode, RevertibleExtendedPointsState};
use super::iterator::{SeriesIterator, ValueType};
use super::selector::Selector;

pub struct RangeVectorSelector {
    pub selector: Selector,
    range_milliseconds: i64,
    iterator: Option<SeriesIterator>,
    matches_subsets: Vec<bool>,
    next_step_t: i64,
    floats: FPointRingBuffer,
    histograms: HPointRingBuffer,
    step_data: RangeVectorStepData,
    evaluation_stats: Option<OperatorEvaluationStats>,
    planning_node_id: i64,
    extended_points_state: Option<RevertibleExtendedPointsState>,
}

impl std::fmt::Debug for RangeVectorSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeVectorSelector")
            .field("next_step_t", &self.next_step_t)
            .field("planning_node_id", &self.planning_node_id)
            .finish()
    }
}

impl RangeVectorSelector {
    pub fn new(
        selector: Selector,
        tracker: Arc<MemoryConsumptionTracker>,
        planning_node_id: i64,
    ) -> Self {
        let mode = if selector.anchored {
            Some(ExtendedPointsMode::Anchored)
        } else if selector.smoothed {
            Some(if selector.counter_aware {
                ExtendedPointsMode::SmoothedCounter
            } else {
                ExtendedPointsMode::Smoothed
            })
        } else {
            None
        };
        let anchored = selector.anchored;
        let smoothed = selector.smoothed;
        Self {
            selector,
            range_milliseconds: 0,
            iterator: None,
            matches_subsets: Vec::new(),
            next_step_t: 0,
            floats: FPointRingBuffer::new(Arc::clone(&tracker)),
            histograms: HPointRingBuffer::new(Arc::clone(&tracker)),
            step_data: RangeVectorStepData {
                floats: None,
                histograms: None,
                mixed_in_extended_range: false,
                step_t: 0,
                range_start: 0,
                range_end: 0,
                anchored,
                smoothed,
            },
            evaluation_stats: None,
            planning_node_id,
            extended_points_state: mode
                .map(|mode| RevertibleExtendedPointsState::new(mode, Arc::clone(&tracker))),
        }
    }

    fn fill_buffer(&mut self, range_start: i64, range_end: i64) -> Result<(), Error> {
        let Some(iterator) = &mut self.iterator else {
            return Ok(());
        };
        loop {
            match iterator.next() {
                ValueType::None => {
                    if let Some(err) = iterator.err() {
                        return Err(err);
                    }
                    return Ok(());
                }
                ValueType::Float => {
                    let (t, f) = iterator.at();
                    if f.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS || t <= range_start {
                        continue;
                    }
                    self.floats
                        .append(FPoint::new(t, f), &self.selector.tracker)?;
                    if t >= range_end {
                        return Ok(());
                    }
                }
                ValueType::FloatHistogram => {
                    let t = iterator.at_t();
                    if t <= range_start {
                        continue;
                    }
                    let (_, histogram) = iterator.at_float_histogram();
                    if histogram.as_ref().is_some_and(|histogram| {
                        histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                    }) {
                        continue;
                    }
                    self.histograms
                        .append(HPoint::new(t, histogram), &self.selector.tracker)?;
                    if t >= range_end {
                        return Ok(());
                    }
                }
            }
        }
    }
}

impl Operator for RangeVectorSelector {
    fn expression_position(&self) -> PositionRange {
        self.selector.expression_position
    }

    fn close(&mut self) {
        self.floats.close(&self.selector.tracker);
        self.histograms.close(&self.selector.tracker);
        self.selector.close();
        if let Some(mut stats) = self.evaluation_stats.take() {
            stats.close();
        }
    }

    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.evaluation_stats = Some(OperatorEvaluationStats::new_with_tracker(
            self.selector.time_range,
            Arc::clone(&self.selector.tracker),
            self.selector.query_stats.clone().unwrap_or_default(),
            self.selector.subsets.len(),
        )?);
        self.selector.prepare()
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.floats.close(&self.selector.tracker);
        self.histograms.close(&self.selector.tracker);
        self.iterator = None;
        self.selector.finished_reading();
        self.selector.close();
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let stats = self
            .evaluation_stats
            .take()
            .ok_or_else(|| Error::from("not prepared"))?;
        Ok((stats, Annotations::new()))
    }
}

impl SeriesOperator for RangeVectorSelector {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.range_milliseconds = self.selector.range_ms;
        self.selector.series_metadata(matchers)
    }
}

impl RangeVectorOperator for RangeVectorSelector {
    fn next_series(&mut self) -> Result<(), Error> {
        let (series, matches_subsets) = self.selector.next_series()?;
        self.matches_subsets = matches_subsets;
        self.iterator = Some(SeriesIterator::new(
            Arc::clone(&series),
            self.selector.skip_histogram_buckets,
        ));
        self.next_step_t = self.selector.time_range.start_t;
        self.floats.reset();
        self.histograms.reset();
        if let Some(state) = &mut self.extended_points_state {
            state.reset();
        }
        Ok(())
    }

    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        if self.next_step_t > self.selector.time_range.end_t {
            return Err(EOS);
        }

        self.step_data.floats = None;
        self.step_data.histograms = None;
        self.step_data.step_t = self.next_step_t;
        let mut range_end = self.next_step_t;
        self.next_step_t += self.selector.time_range.interval_milliseconds;
        if let Some(timestamp) = self.selector.timestamp {
            range_end = timestamp;
        }
        range_end -= self.selector.offset_ms;
        let mut range_start = range_end - self.range_milliseconds;
        let original_range_start = range_start;
        let original_range_end = range_end;

        if self.selector.anchored {
            range_start -= self.selector.lookback_delta_ms;
        } else if self.selector.smoothed {
            range_start -= self.selector.lookback_delta_ms;
            range_end += self.selector.lookback_delta_ms;
        }

        if (self.selector.anchored || self.selector.smoothed)
            && self.extended_points_state.is_some()
        {
            if let Some(state) = &mut self.extended_points_state {
                state.undo_changes(&mut self.floats)?;
            }
        }

        self.floats.discard_points_at_or_before(range_start);
        self.histograms.discard_points_at_or_before(range_start);

        let fill_buffer_required = !((self.floats.count() > 0
            && self.floats.last().t >= range_end)
            || (self.histograms.count() > 0 && self.histograms.last_t() >= range_end));
        if fill_buffer_required {
            self.fill_buffer(range_start, range_end)?;
        }

        if let Some(stats) = &mut self.evaluation_stats {
            stats.track_samples_for_range_vector_selector(
                self.step_data.step_t,
                &self.floats,
                &self.histograms,
                original_range_start,
                original_range_end,
                self.selector.timestamp.is_some(),
                &self.matches_subsets,
                self.planning_node_id,
            )?;
        }

        self.step_data.mixed_in_extended_range = (self.selector.anchored || self.selector.smoothed)
            && self.floats.count_between(range_start, range_end) > 0
            && self.histograms.count_between(range_start, range_end) > 0;

        if self.selector.anchored_resets_changes {
            self.step_data.floats =
                Some(self.floats.view_until_searching_backwards(
                    original_range_end,
                    self.step_data.floats.take(),
                ));
        } else if (self.selector.anchored || self.selector.smoothed)
            && self.extended_points_state.is_some()
        {
            if self.floats.count() > 0 && self.floats.point_at(0).t > original_range_end {
                self.step_data.floats = Some(self.floats.view_until_searching_backwards(
                    original_range_end,
                    self.step_data.floats.take(),
                ));
            } else {
                if let Some(state) = &mut self.extended_points_state {
                    state.apply_boundary_mutations(
                        &mut self.floats,
                        original_range_start,
                        original_range_end,
                        range_end,
                    )?;
                }
                self.step_data.floats = Some(self.floats.view_all(self.step_data.floats.take()));
            }
        } else {
            self.step_data.floats = Some(
                self.floats
                    .view_until_searching_backwards(range_end, self.step_data.floats.take()),
            );
        }

        self.step_data.histograms = Some(
            self.histograms
                .view_until_searching_backwards(range_end, self.step_data.histograms.take()),
        );
        self.step_data.range_start = original_range_start;
        self.step_data.range_end = original_range_end;
        Ok(self.step_data.clone())
    }
}
