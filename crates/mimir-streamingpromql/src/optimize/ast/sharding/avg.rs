//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/avg.go

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    Annotations, Error, InstantVectorOperator, InstantVectorSeriesData, Matcher, Operator,
    OperatorEvaluationStats, PrepareParams, SeriesMetadata, SeriesOperator,
};

/// ShardedAvg passes through all data from its inner operator unchanged, but halves all sample
/// statistics reported by the inner operator. This corrects for the double-counting that occurs
/// when both the sum and count legs of a sharded avg() expression process the same underlying data.
pub struct ShardedAvg {
    pub inner: Box<dyn InstantVectorOperator>,
}

impl ShardedAvg {
    pub fn new(inner: Box<dyn InstantVectorOperator>) -> Result<Self, String> {
        Ok(Self { inner })
    }
}

impl Operator for ShardedAvg {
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
        let (mut stats, annotations) = self.inner.finalize()?;
        stats.halve_counts();
        Ok((stats, annotations))
    }
}

impl SeriesOperator for ShardedAvg {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.inner.series_metadata(matchers, tracker)
    }
}

impl InstantVectorOperator for ShardedAvg {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.inner.next_series()
    }
}
