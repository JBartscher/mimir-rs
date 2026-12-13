//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/time.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::pool::get_fpoint_slice;
use crate::types::{
    Annotations, Error, FPoint, Operator, OperatorEvaluationStats, PrepareParams, QueryTimeRange,
    ScalarData, ScalarOperator,
};

#[derive(Clone, Debug)]
pub struct Time {
    pub time_range: QueryTimeRange,
    tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
}

impl Time {
    pub fn new(
        time_range: QueryTimeRange,
        tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            time_range,
            tracker,
            expression_position,
        }
    }
}

impl Operator for Time {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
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

impl ScalarOperator for Time {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let mut samples = get_fpoint_slice(self.time_range.step_count, &self.tracker)?;
        for step in 0..self.time_range.step_count {
            let t = self.time_range.index_time(step as i64);
            samples.push(FPoint::new(t, t as f64 / 1000.0));
        }
        Ok(ScalarData { samples })
    }
}
