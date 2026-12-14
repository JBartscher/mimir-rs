//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/drop_name.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::pool::LabelsMemoryAccounting;
use crate::types::{
    Annotations, Error, InstantVectorOperator, InstantVectorSeriesData, Operator,
    OperatorEvaluationStats, PrepareParams, RangeVectorOperator, RangeVectorStepData,
    SeriesMetadata, SeriesOperator,
};

fn drop_names(
    metadata: &mut [SeriesMetadata],
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    for series in metadata {
        if !series.drop_name {
            continue;
        }
        let old_labels = std::mem::take(&mut series.labels);
        tracker.decrease_memory_consumption_for_labels_compat(&old_labels);
        series.labels = old_labels.drop_metric_name();
        tracker.increase_memory_consumption_for_labels_compat(&series.labels)?;
        series.drop_name = false;
    }
    Ok(())
}

pub struct DropNameInstant {
    inner: Box<dyn InstantVectorOperator>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl DropNameInstant {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self { inner, tracker }
    }
}

impl Operator for DropNameInstant {
    fn expression_position(&self) -> PositionRange {
        self.inner.expression_position()
    }
    fn close(&mut self) {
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
        self.inner.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.inner.finalize()
    }
}

impl SeriesOperator for DropNameInstant {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut metadata = self.inner.series_metadata(matchers, tracker)?;
        drop_names(&mut metadata, &self.tracker)?;
        Ok(metadata)
    }
}

impl InstantVectorOperator for DropNameInstant {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.inner.next_series()
    }
}

pub struct DropNameRange {
    inner: Box<dyn RangeVectorOperator>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl DropNameRange {
    pub fn new(
        inner: Box<dyn RangeVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self { inner, tracker }
    }
}

impl Operator for DropNameRange {
    fn expression_position(&self) -> PositionRange {
        self.inner.expression_position()
    }
    fn close(&mut self) {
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
        self.inner.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.inner.finalize()
    }
}

impl SeriesOperator for DropNameRange {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut metadata = self.inner.series_metadata(matchers, tracker)?;
        drop_names(&mut metadata, &self.tracker)?;
        Ok(metadata)
    }
}

impl RangeVectorOperator for DropNameRange {
    fn next_series(&mut self) -> Result<(), Error> {
        self.inner.next_series()
    }
    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        self.inner.next_step_samples()
    }
    fn eval_fast_float_series(
        &mut self,
        func: crate::types::operator::FastFloatRangeFunc,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<Option<crate::types::data::InstantVectorSeriesData>, Error> {
        self.inner.eval_fast_float_series(func, tracker)
    }
    fn for_each_step_sample(
        &mut self,
        f: &mut dyn FnMut(&crate::types::RangeVectorStepView<'_>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.inner.for_each_step_sample(f)
    }
}
