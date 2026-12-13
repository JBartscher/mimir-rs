//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/scalars/unary_negation_scalar.go.

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    Annotations, Error, Operator, OperatorEvaluationStats, PrepareParams, ScalarData,
    ScalarOperator,
};

pub struct UnaryNegationOfScalar {
    inner: Box<dyn ScalarOperator>,
    expression_position: PositionRange,
}

impl UnaryNegationOfScalar {
    pub fn new(inner: Box<dyn ScalarOperator>, expression_position: PositionRange) -> Self {
        Self {
            inner,
            expression_position,
        }
    }
}

impl Operator for UnaryNegationOfScalar {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }
    fn close(&mut self) {
        self.inner.close();
    }
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: std::sync::Arc<MemoryConsumptionTracker>,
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
        self.inner.finalize()
    }
}

impl ScalarOperator for UnaryNegationOfScalar {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let mut values = self.inner.get_values()?;
        for sample in &mut values.samples {
            sample.f = -sample.f;
        }
        Ok(values)
    }
}
