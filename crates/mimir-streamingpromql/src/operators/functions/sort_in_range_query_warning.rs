//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/sort_in_range_query_warning.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::annotations::{new_sort_in_range_query_warning, Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, SeriesMetadata};
use crate::types::operator::{InstantVectorOperator, Matcher, Operator, PrepareParams};
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

pub struct SortInRangeQueryWarning {
    pub inner: Box<dyn InstantVectorOperator>,
    pub expression_position: PositionRange,
}

impl SortInRangeQueryWarning {
    pub fn new(inner: Box<dyn InstantVectorOperator>, expression_position: PositionRange) -> Self {
        Self {
            inner,
            expression_position,
        }
    }
}

impl Operator for SortInRangeQueryWarning {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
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
        let (stats, mut annotations) = finalize_and_combine(vec![self.inner.as_mut()])?;
        annotations.add(new_sort_in_range_query_warning(self.expression_position));
        Ok((stats, annotations))
    }
}

impl crate::types::operator::SeriesOperator for SortInRangeQueryWarning {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.inner.series_metadata(matchers, tracker)
    }
}

impl InstantVectorOperator for SortInRangeQueryWarning {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.inner.next_series()
    }
}
