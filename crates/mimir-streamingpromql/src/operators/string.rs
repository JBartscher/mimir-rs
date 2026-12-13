//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/string.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::string_literal;

use crate::types::{
    Annotations, Error, Operator, OperatorEvaluationStats, PrepareParams, QueryTimeRange,
    StringOperator,
};

#[derive(Clone, Debug)]
pub struct StringLiteral {
    pub value: String,
    time_range: QueryTimeRange,
    expression_position: PositionRange,
}

impl StringLiteral {
    pub fn new(
        value: String,
        time_range: QueryTimeRange,
        _tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            value,
            time_range,
            expression_position,
        }
    }
}

impl Operator for StringLiteral {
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

impl StringOperator for StringLiteral {
    fn get_value(&self) -> String {
        self.value.clone()
    }

    fn get_value_bytes(&self) -> Vec<u8> {
        string_literal::decode_value(&self.value)
    }
}
