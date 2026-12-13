//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec/operators.go,
//! instant_vector_operator.go, range_vector_operator.go and scalar_operator.go.

use std::sync::Arc;

use mimir_promql::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;

use super::executor::{
    GroupEvaluator, InstantVectorRemoteExecutionResponse, RangeVectorRemoteExecutionResponse,
    RemoteExecutionResponse, ScalarRemoteExecutionResponse,
};
use crate::planning::Node;
use crate::types::{
    Annotations, Error, InstantVectorOperator, InstantVectorSeriesData, Matcher, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, RangeVectorOperator,
    RangeVectorStepData, ScalarData, ScalarOperator, SeriesMetadata, SeriesOperator, EOS,
};

const ERR_NOT_PREPARED: &str = "remote execution operator used before Prepare";

/// Go `finishedReading`: merges the remote statistics into the local query statistics,
/// without the samples processed, which the overall evaluation stats account for.
pub fn finished_reading(
    resp: &mut dyn RemoteExecutionResponse,
    local_stats: Option<SafeStats>,
) -> Result<(), Error> {
    let mut remote_stats = resp.finished_reading()?;
    if let Some(local_stats) = local_stats {
        remote_stats.samples_processed = 0;
        local_stats.merge(&SafeStats::from(remote_stats));
    }
    Ok(())
}

pub struct InstantVectorRemoteExec {
    pub node: Box<dyn Node>,
    pub time_range: QueryTimeRange,
    pub group_evaluator: Arc<dyn GroupEvaluator>,
    expression_position: PositionRange,
    resp: Option<Box<dyn InstantVectorRemoteExecutionResponse>>,
    finished_reading_called: bool,
}

impl InstantVectorRemoteExec {
    pub fn new(
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
        group_evaluator: Arc<dyn GroupEvaluator>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            node,
            time_range,
            group_evaluator,
            expression_position,
            resp: None,
            finished_reading_called: false,
        }
    }

    fn resp(&mut self) -> Result<&mut Box<dyn InstantVectorRemoteExecutionResponse>, Error> {
        self.resp
            .as_mut()
            .ok_or_else(|| Error::Message(ERR_NOT_PREPARED.into()))
    }
}

impl Operator for InstantVectorRemoteExec {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        if let Some(resp) = self.resp.as_mut() {
            resp.close();
        }
        self.finished_reading_called = true;
    }

    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.resp = Some(
            self.group_evaluator
                .create_instant_vector_execution(self.node.clone_box(), self.time_range)?,
        );
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.resp()?.start()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        if self.finished_reading_called {
            return Ok(());
        }
        self.finished_reading_called = true;
        let local_stats = self.group_evaluator.local_stats();
        finished_reading(self.resp()?.as_mut(), local_stats)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.resp()?.finalize()
    }
}

impl SeriesOperator for InstantVectorRemoteExec {
    fn series_metadata(
        &mut self,
        _matchers: &[Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.resp()?.get_series_metadata()
    }
}

impl InstantVectorOperator for InstantVectorRemoteExec {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.resp()?.get_next_series()
    }
}

pub struct RangeVectorRemoteExec {
    pub node: Box<dyn Node>,
    pub time_range: QueryTimeRange,
    pub group_evaluator: Arc<dyn GroupEvaluator>,
    expression_position: PositionRange,
    resp: Option<Box<dyn RangeVectorRemoteExecutionResponse>>,
    finished_reading_called: bool,
    steps_read_for_current_series: usize,
}

impl RangeVectorRemoteExec {
    pub fn new(
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
        group_evaluator: Arc<dyn GroupEvaluator>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            node,
            time_range,
            group_evaluator,
            expression_position,
            resp: None,
            finished_reading_called: false,
            steps_read_for_current_series: 0,
        }
    }

    fn resp(&mut self) -> Result<&mut Box<dyn RangeVectorRemoteExecutionResponse>, Error> {
        self.resp
            .as_mut()
            .ok_or_else(|| Error::Message(ERR_NOT_PREPARED.into()))
    }
}

impl Operator for RangeVectorRemoteExec {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        if let Some(resp) = self.resp.as_mut() {
            resp.close();
        }
        self.finished_reading_called = true;
    }

    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.resp = Some(
            self.group_evaluator
                .create_range_vector_execution(self.node.clone_box(), self.time_range)?,
        );
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.resp()?.start()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        if self.finished_reading_called {
            return Ok(());
        }
        self.finished_reading_called = true;
        let local_stats = self.group_evaluator.local_stats();
        finished_reading(self.resp()?.as_mut(), local_stats)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.resp()?.finalize()
    }
}

impl SeriesOperator for RangeVectorRemoteExec {
    fn series_metadata(
        &mut self,
        _matchers: &[Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.resp()?.get_series_metadata()
    }
}

impl RangeVectorOperator for RangeVectorRemoteExec {
    fn next_series(&mut self) -> Result<(), Error> {
        self.steps_read_for_current_series = 0;
        self.resp()?.advance_to_next_series()
    }

    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        if self.steps_read_for_current_series >= self.time_range.step_count {
            return Err(EOS);
        }
        self.steps_read_for_current_series += 1;
        self.resp()?.get_next_step_samples()
    }
}

pub struct ScalarRemoteExec {
    pub node: Box<dyn Node>,
    pub time_range: QueryTimeRange,
    pub group_evaluator: Arc<dyn GroupEvaluator>,
    expression_position: PositionRange,
    resp: Option<Box<dyn ScalarRemoteExecutionResponse>>,
    finished_reading_called: bool,
}

impl ScalarRemoteExec {
    pub fn new(
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
        group_evaluator: Arc<dyn GroupEvaluator>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            node,
            time_range,
            group_evaluator,
            expression_position,
            resp: None,
            finished_reading_called: false,
        }
    }

    fn resp(&mut self) -> Result<&mut Box<dyn ScalarRemoteExecutionResponse>, Error> {
        self.resp
            .as_mut()
            .ok_or_else(|| Error::Message(ERR_NOT_PREPARED.into()))
    }
}

impl Operator for ScalarRemoteExec {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        if let Some(resp) = self.resp.as_mut() {
            resp.close();
        }
        self.finished_reading_called = true;
    }

    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.resp = Some(
            self.group_evaluator
                .create_scalar_execution(self.node.clone_box(), self.time_range)?,
        );
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.resp()?.start()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        if self.finished_reading_called {
            return Ok(());
        }
        self.finished_reading_called = true;
        let local_stats = self.group_evaluator.local_stats();
        finished_reading(self.resp()?.as_mut(), local_stats)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.resp()?.finalize()
    }
}

impl ScalarOperator for ScalarRemoteExec {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        self.resp()?.get_values()
    }
}
