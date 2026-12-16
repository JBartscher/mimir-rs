//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/split_operator.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;

use super::cache_operator::{
    append_fpoints, append_hpoints, prepare_cache_operators, CacheOperator, TimeNow,
};
use super::merge_series_metadata::{
    merge_series_metadata_from_multiple_sources, SeriesMetadataSource, SourceSeriesIndices,
};
use crate::operators::operator_buffer::InstantVectorOperatorBuffer;
use crate::types::pool::{put_fpoint_slice, put_hpoint_slice};
use crate::types::{
    Annotations, Error, InstantVectorOperator, InstantVectorSeriesData, Matcher, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, SeriesMetadata, SeriesOperator, EOS,
};

enum RangeOperator {
    Cache(Box<CacheOperator>),
    Other(Box<dyn InstantVectorOperator>),
}

impl RangeOperator {
    fn operator(&mut self) -> &mut dyn InstantVectorOperator {
        match self {
            Self::Cache(operator) => operator.as_mut(),
            Self::Other(operator) => operator.as_mut(),
        }
    }

    fn operator_ref(&self) -> &dyn InstantVectorOperator {
        match self {
            Self::Cache(operator) => operator.as_ref(),
            Self::Other(operator) => operator.as_ref(),
        }
    }
}

enum RangeState {
    Unread(RangeOperator),
    Buffered(InstantVectorOperatorBuffer),
    Taken,
}

/// Go `splitRange`.
pub struct SplitRange {
    state: RangeState,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl SplitRange {
    pub fn new(
        operator: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            state: RangeState::Unread(RangeOperator::Other(operator)),
            tracker,
        }
    }

    pub fn new_cache(operator: CacheOperator, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            state: RangeState::Unread(RangeOperator::Cache(Box::new(operator))),
            tracker,
        }
    }

    pub fn into_operator(self) -> Box<dyn InstantVectorOperator> {
        match self.state {
            RangeState::Unread(RangeOperator::Cache(operator)) => operator,
            RangeState::Unread(RangeOperator::Other(operator)) => operator,
            RangeState::Buffered(_) | RangeState::Taken => {
                Box::new(crate::operators::NoOpInstant::new(
                    QueryTimeRange::default(),
                    Arc::clone(&self.tracker),
                ))
            }
        }
    }

    fn operator(&mut self) -> Option<&mut dyn InstantVectorOperator> {
        match &mut self.state {
            RangeState::Unread(operator) => Some(operator.operator()),
            RangeState::Buffered(buffer) => Some(buffer.source_mut()),
            RangeState::Taken => None,
        }
    }

    fn cache_operator(&mut self) -> Option<&mut CacheOperator> {
        match &mut self.state {
            RangeState::Unread(RangeOperator::Cache(operator)) => Some(operator.as_mut()),
            _ => None,
        }
    }

    fn get_series(&mut self, series_idx: usize) -> Result<InstantVectorSeriesData, Error> {
        match &mut self.state {
            RangeState::Buffered(buffer) => Ok(buffer.get_series(&[series_idx])?.remove(0)),
            _ => Err(Error::Message(
                "split range series read before series metadata".into(),
            )),
        }
    }
}

impl SeriesMetadataSource for SplitRange {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let RangeState::Unread(mut operator) =
            std::mem::replace(&mut self.state, RangeState::Taken)
        else {
            return Err(Error::Message(
                "split range series metadata read twice".into(),
            ));
        };
        let series = operator
            .operator()
            .series_metadata(matchers, Arc::clone(tracker))?;
        let boxed: Box<dyn InstantVectorOperator> = match operator {
            RangeOperator::Cache(operator) => operator,
            RangeOperator::Other(operator) => operator,
        };
        self.state = RangeState::Buffered(InstantVectorOperatorBuffer::new(
            boxed,
            None,
            series.len().saturating_sub(1),
            Arc::clone(&self.tracker),
        ));
        Ok(series)
    }
}

/// Go `TimeRangeSplitOperator`.
pub struct TimeRangeSplitOperator {
    tracker: Arc<MemoryConsumptionTracker>,
    time_range: QueryTimeRange,
    ranges: Vec<SplitRange>,
    output_series: std::collections::VecDeque<SourceSeriesIndices>,
    query_stats: SafeStats,
    time_now: TimeNow,
    expression_position: PositionRange,
}

impl TimeRangeSplitOperator {
    pub fn new(
        ranges: Vec<SplitRange>,
        tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
        query_stats: SafeStats,
        time_now: TimeNow,
    ) -> Self {
        let expression_position = ranges
            .first()
            .map(|r| match &r.state {
                RangeState::Unread(operator) => operator.operator_ref().expression_position(),
                _ => PositionRange::default(),
            })
            .unwrap_or_default();
        Self {
            tracker,
            time_range,
            ranges,
            output_series: Default::default(),
            query_stats,
            time_now,
            expression_position,
        }
    }

    fn all_children_are_cache_operators(&self) -> bool {
        !self.ranges.is_empty()
            && self
                .ranges
                .iter()
                .all(|r| matches!(r.state, RangeState::Unread(RangeOperator::Cache(_))))
    }
}

impl Operator for TimeRangeSplitOperator {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        for r in &mut self.ranges {
            if let Some(operator) = r.operator() {
                operator.close();
            }
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        if self.all_children_are_cache_operators() {
            let now = (self.time_now)();
            let mut operators: Vec<&mut CacheOperator> = self
                .ranges
                .iter_mut()
                .filter_map(SplitRange::cache_operator)
                .collect();
            return prepare_cache_operators(params, &mut operators, now);
        }
        for r in &mut self.ranges {
            if let Some(operator) = r.operator() {
                operator.prepare(params, Arc::clone(&tracker))?;
            }
        }
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        for r in &mut self.ranges {
            if let Some(operator) = r.operator() {
                operator.after_prepare()?;
            }
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        for r in &mut self.ranges {
            if let Some(operator) = r.operator() {
                operator.finished_reading()?;
            }
            if let RangeState::Buffered(buffer) = &mut r.state {
                buffer.finished_reading();
            }
        }
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut combined_stats: Option<OperatorEvaluationStats> = None;
        let mut combined_annotations = Annotations::new();
        for r in &mut self.ranges {
            let Some(operator) = r.operator() else {
                continue;
            };
            let (mut range_stats, range_annotations) = operator.finalize()?;
            if combined_stats.is_none() {
                combined_stats = Some(OperatorEvaluationStats::new_with_tracker(
                    self.time_range,
                    Arc::clone(&self.tracker),
                    self.query_stats.clone(),
                    range_stats.get_subset_count(),
                )?);
            }
            if let Some(combined) = combined_stats.as_mut() {
                combined.add_sub_range(&range_stats)?;
            }
            range_stats.close();
            combined_annotations.merge(&range_annotations);
        }
        let stats = match combined_stats {
            Some(stats) => stats,
            None => OperatorEvaluationStats::new_with_tracker(
                self.time_range,
                Arc::clone(&self.tracker),
                self.query_stats.clone(),
                0,
            )?,
        };
        Ok((stats, combined_annotations))
    }
}

impl SeriesOperator for TimeRangeSplitOperator {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if self.ranges.len() < 2 {
            return Err(Error::Message(format!(
                "TimeRangeSplitOperator requires at least two ranges, but has {}",
                self.ranges.len()
            )));
        }
        let (series, output_series) =
            merge_series_metadata_from_multiple_sources(&mut self.ranges, matchers, &tracker)?;
        self.output_series = output_series.into();
        Ok(series)
    }
}

impl InstantVectorOperator for TimeRangeSplitOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let Some(source_series_indices) = self.output_series.pop_front() else {
            return Err(EOS);
        };
        let mut floats = Vec::new();
        let mut histograms = Vec::new();
        for (range_idx, source_series_idx) in source_series_indices.iter().enumerate() {
            if *source_series_idx < 0 {
                continue;
            }
            let mut data = self.ranges[range_idx].get_series(*source_series_idx as usize)?;
            if floats.capacity() == 0 {
                floats = std::mem::take(&mut data.floats);
            } else {
                append_fpoints(&mut floats, &data.floats, &self.tracker)?;
                put_fpoint_slice(&mut data.floats, &self.tracker);
            }
            if histograms.capacity() == 0 {
                histograms = std::mem::take(&mut data.histograms);
            } else {
                append_hpoints(&mut histograms, &mut data.histograms, &self.tracker)?;
                put_hpoint_slice(&mut data.histograms, &self.tracker);
            }
        }
        Ok(InstantVectorSeriesData { floats, histograms })
    }
}
