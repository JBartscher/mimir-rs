//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/no_op.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    Annotations, Error, InstantVectorOperator, InstantVectorSeriesData, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, RangeVectorOperator,
    RangeVectorStepData, SeriesMetadata, EOS,
};

#[derive(Clone, Debug)]
pub struct NoOpInstant {
    time_range: QueryTimeRange,
}

impl NoOpInstant {
    pub fn new(time_range: QueryTimeRange, _tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self { time_range }
    }
}

impl Operator for NoOpInstant {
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
                self.time_range,
                0,
                mimir_proto::statspb::SafeStats::new(),
            ),
            Annotations::new(),
        ))
    }
}

impl crate::types::SeriesOperator for NoOpInstant {
    fn series_metadata(
        &mut self,
        _matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Ok(Vec::new())
    }
}

impl InstantVectorOperator for NoOpInstant {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        Err(EOS)
    }
}

#[derive(Clone, Debug)]
pub struct NoOpRange {
    time_range: QueryTimeRange,
}

impl NoOpRange {
    pub fn new(time_range: QueryTimeRange, _tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self { time_range }
    }
}

impl Operator for NoOpRange {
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
                self.time_range,
                0,
                mimir_proto::statspb::SafeStats::new(),
            ),
            Annotations::new(),
        ))
    }
}

impl crate::types::SeriesOperator for NoOpRange {
    fn series_metadata(
        &mut self,
        _matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Ok(Vec::new())
    }
}

impl RangeVectorOperator for NoOpRange {
    fn next_series(&mut self) -> Result<(), Error> {
        Err(EOS)
    }
    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        Err(EOS)
    }
    fn eval_fast_float_series(
        &mut self,
        _func: crate::types::operator::FastFloatRangeFunc,
        _tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<Option<crate::types::data::InstantVectorSeriesData>, Error> {
        Ok(None)
    }
    fn for_each_step_sample(
        &mut self,
        _f: &mut dyn FnMut(&crate::types::RangeVectorStepView<'_>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        Ok(())
    }
}
