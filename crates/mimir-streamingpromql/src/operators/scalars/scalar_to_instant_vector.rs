//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/scalars/scalar_to_instant_vector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::Labels;

use crate::types::pool::LabelsMemoryAccounting;
use crate::types::{
    pool::get_series_metadata_slice, Annotations, Error, InstantVectorOperator,
    InstantVectorSeriesData, Operator, OperatorEvaluationStats, PrepareParams, ScalarOperator,
    SeriesMetadata, SeriesOperator,
};

pub struct ScalarToInstantVector {
    scalar: Box<dyn ScalarOperator>,
    tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
    consumed: bool,
}

impl ScalarToInstantVector {
    pub fn new(
        scalar: Box<dyn ScalarOperator>,
        expression_position: PositionRange,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            scalar,
            tracker,
            expression_position,
            consumed: false,
        }
    }
}

impl Operator for ScalarToInstantVector {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }
    fn close(&mut self) {
        self.scalar.close();
    }
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.scalar.prepare(params, tracker)
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        self.scalar.after_prepare()
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        self.scalar.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.scalar.finalize()
    }
}

impl SeriesOperator for ScalarToInstantVector {
    fn series_metadata(
        &mut self,
        _matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut metadata = get_series_metadata_slice(1, &self.tracker)?;
        self.tracker
            .increase_memory_consumption_for_labels_compat(&Labels::empty())?;
        metadata.push(SeriesMetadata {
            labels: Labels::empty(),
            drop_name: false,
        });
        Ok(metadata)
    }
}

impl InstantVectorOperator for ScalarToInstantVector {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.consumed {
            return Err(crate::types::EOS);
        }
        let scalar_value = self.scalar.get_values()?;
        self.consumed = true;
        Ok(InstantVectorSeriesData {
            floats: scalar_value.samples,
            histograms: Vec::new(),
        })
    }
}
