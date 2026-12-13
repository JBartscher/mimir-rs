//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/split_operator.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{
    Error, InstantVectorOperator, Matcher, Operator, OperatorEvaluationStats, PrepareParams,
    SeriesOperator, EOS,
};
use crate::types::Annotations;

use super::buffer::InstantVectorBuffer;
use super::cache_operator::CacheOperator;
use super::merge_series_metadata::{
    merge_series_metadata_from_sources_mut, SeriesMetadataSourceMut, SplitOrCacheOutputSeries,
};

#[allow(clippy::large_enum_variant)]
pub enum SplitOperator {
    Cache(CacheOperator),
    Other(Box<dyn InstantVectorOperator>),
}

impl SplitOperator {
    fn as_operator_ref(&self) -> &dyn InstantVectorOperator {
        match self {
            Self::Cache(operator) => operator,
            Self::Other(operator) => operator.as_ref(),
        }
    }

    fn as_operator_mut(&mut self) -> &mut dyn InstantVectorOperator {
        match self {
            Self::Cache(operator) => operator,
            Self::Other(operator) => operator.as_mut(),
        }
    }

    pub fn as_cache_mut(&mut self) -> Option<&mut CacheOperator> {
        match self {
            Self::Cache(operator) => Some(operator),
            Self::Other(_) => None,
        }
    }

    pub fn is_cache(&self) -> bool {
        matches!(self, Self::Cache(_))
    }
}

pub struct SplitRange {
    operator: SplitOperator,
    buffer: Option<InstantVectorBuffer>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl SplitRange {
    pub fn new(
        operator: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            operator: SplitOperator::Other(operator),
            buffer: None,
            tracker,
        }
    }

    pub fn new_cache(operator: CacheOperator, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            operator: SplitOperator::Cache(operator),
            buffer: None,
            tracker,
        }
    }

    pub fn cache_operator_mut(&mut self) -> Option<&mut CacheOperator> {
        self.operator.as_cache_mut()
    }

    fn operator_ref(&self) -> &dyn InstantVectorOperator {
        match self.buffer.as_ref() {
            Some(buffer) => buffer.source(),
            None => self.operator.as_operator_ref(),
        }
    }

    fn operator_mut(&mut self) -> &mut dyn InstantVectorOperator {
        match self.buffer.as_mut() {
            Some(buffer) => buffer.source_mut(),
            None => self.operator.as_operator_mut(),
        }
    }

    fn finish_buffer(&mut self) {
        if let Some(mut buffer) = self.buffer.take() {
            buffer.finished_reading();
        }
    }

    fn release_buffered_data(&mut self) {
        if let Some(buffer) = &mut self.buffer {
            buffer.finished_reading();
        }
    }

    pub fn into_operator(self) -> Box<dyn InstantVectorOperator> {
        match self.buffer {
            Some(buffer) => Box::new(BufferOperatorAdapter { buffer }),
            None => match self.operator {
                SplitOperator::Cache(operator) => Box::new(operator),
                SplitOperator::Other(operator) => operator,
            },
        }
    }
}

impl SeriesMetadataSourceMut for SplitRange {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if self.buffer.is_some() {
            return Err("cannot call SeriesMetadata on a split range twice".into());
        }
        let series = self
            .operator
            .as_operator_mut()
            .series_metadata(matchers, Arc::clone(tracker))?;
        let source = match std::mem::replace(
            &mut self.operator,
            SplitOperator::Other(Box::new(EmptyInstantVectorOperator)),
        ) {
            SplitOperator::Cache(operator) => Box::new(operator),
            SplitOperator::Other(operator) => operator,
        };
        self.buffer = Some(InstantVectorBuffer::new(
            source,
            series.len().saturating_sub(1),
            Arc::clone(&self.tracker),
        ));
        Ok(series)
    }
}

pub struct TimeRangeSplitOperator {
    pub tracker: Arc<MemoryConsumptionTracker>,
    pub time_range: QueryTimeRange,
    pub ranges: Vec<SplitRange>,
    output_series: Vec<SplitOrCacheOutputSeries>,
    next_output_series_idx: usize,
    prepared: bool,
}

impl TimeRangeSplitOperator {
    pub fn new(
        ranges: Vec<SplitRange>,
        tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
    ) -> Self {
        Self {
            tracker,
            time_range,
            ranges,
            output_series: Vec::new(),
            next_output_series_idx: 0,
            prepared: false,
        }
    }

    fn validate_ranges(&self) -> Result<(), Error> {
        if self.ranges.len() < 2 {
            return Err(format!(
                "TimeRangeSplitOperator requires at least two ranges, but has {}",
                self.ranges.len()
            )
            .into());
        }
        Ok(())
    }
}

impl Operator for TimeRangeSplitOperator {
    fn expression_position(&self) -> PositionRange {
        self.ranges
            .first()
            .map(|range| range.operator_ref().expression_position())
            .unwrap_or_default()
    }

    fn close(&mut self) {
        for range in &mut self.ranges {
            range.release_buffered_data();
            range.operator_mut().close();
            range.finish_buffer();
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        if self.prepared {
            return Err("time range split operator already prepared".into());
        }
        self.prepared = true;
        let all_cache =
            !self.ranges.is_empty() && self.ranges.iter().all(|range| range.operator.is_cache());
        if all_cache {
            let now = self
                .ranges
                .first_mut()
                .and_then(|range| range.operator.as_cache_mut())
                .map(|operator| operator.evaluation_time_ms)
                .unwrap_or(0);
            let mut cache_operators = Vec::with_capacity(self.ranges.len());
            for range in &mut self.ranges {
                if let Some(operator) = range.cache_operator_mut() {
                    cache_operators.push(operator);
                }
            }
            return CacheOperator::prepare_cache_operators(&mut cache_operators, params, now);
        }
        for range in &mut self.ranges {
            range.operator_mut().prepare(params, Arc::clone(&tracker))?;
        }
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        for range in &mut self.ranges {
            range.operator_mut().after_prepare()?;
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        for range in &mut self.ranges {
            range.operator_mut().finished_reading()?;
            range.release_buffered_data();
        }
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut combined_stats: Option<OperatorEvaluationStats> = None;
        let mut combined_annotations = Annotations::new();
        for range in &mut self.ranges {
            let (mut range_stats, range_annotations) = range.operator_mut().finalize()?;
            if combined_stats.is_none() {
                combined_stats = Some(OperatorEvaluationStats::new_with_tracker(
                    self.time_range,
                    Arc::clone(&self.tracker),
                    mimir_proto::statspb::SafeStats::new(),
                    range_stats.get_subset_count(),
                )?);
            }
            if let Some(stats) = &mut combined_stats {
                stats.add_sub_range(&range_stats)?;
            }
            range_stats.close();
            combined_annotations.merge(&range_annotations);
        }
        combined_stats
            .map(|stats| (stats, combined_annotations))
            .ok_or_else(|| "time range split operator has no ranges".into())
    }
}

impl SeriesOperator for TimeRangeSplitOperator {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.validate_ranges()?;
        let (series, output_series) =
            merge_series_metadata_from_sources_mut(&mut self.ranges, matchers, &tracker)?;
        self.output_series = output_series;
        self.next_output_series_idx = 0;
        Ok(series)
    }
}

impl InstantVectorOperator for TimeRangeSplitOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.next_output_series_idx >= self.output_series.len() {
            return Err(EOS);
        }
        let output_idx = self.next_output_series_idx;
        self.next_output_series_idx += 1;
        let source_indices =
            std::mem::take(&mut self.output_series[output_idx].source_series_indices);
        let mut result = InstantVectorSeriesData::default();
        for (range_idx, source_idx) in source_indices.into_iter().enumerate() {
            if source_idx < 0 {
                continue;
            }
            let range = self
                .ranges
                .get_mut(range_idx)
                .ok_or_else(|| Error::from("split output series references missing range"))?;
            let buffer = range.buffer.as_mut().ok_or_else(|| {
                Error::from("split range buffer was not initialized by SeriesMetadata")
            })?;
            let mut data = buffer
                .get_series(&[source_idx as usize])?
                .into_iter()
                .next()
                .unwrap_or_default();
            if result.floats.is_empty() {
                result.floats = std::mem::take(&mut data.floats);
            } else {
                result.floats.append(&mut data.floats);
            }
            if result.histograms.is_empty() {
                result.histograms = std::mem::take(&mut data.histograms);
            } else {
                result.histograms.append(&mut data.histograms);
            }
        }
        Ok(result)
    }
}

struct BufferOperatorAdapter {
    buffer: InstantVectorBuffer,
}

impl Operator for BufferOperatorAdapter {
    fn expression_position(&self) -> PositionRange {
        self.buffer.source().expression_position()
    }

    fn close(&mut self) {
        self.buffer.finished_reading();
        self.buffer.source_mut().close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.buffer.source_mut().prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.buffer.source_mut().after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        let result = self.buffer.source_mut().finished_reading();
        self.buffer.finished_reading();
        result
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.buffer.source_mut().finalize()
    }
}

impl SeriesOperator for BufferOperatorAdapter {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.buffer.source_mut().series_metadata(matchers, tracker)
    }
}

impl InstantVectorOperator for BufferOperatorAdapter {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        Err(EOS)
    }
}

struct EmptyInstantVectorOperator;

impl Operator for EmptyInstantVectorOperator {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }

    fn close(&mut self) {}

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

impl SeriesOperator for EmptyInstantVectorOperator {
    fn series_metadata(
        &mut self,
        _matchers: &[Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Ok(Vec::new())
    }
}

impl InstantVectorOperator for EmptyInstantVectorOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        Err(EOS)
    }
}
