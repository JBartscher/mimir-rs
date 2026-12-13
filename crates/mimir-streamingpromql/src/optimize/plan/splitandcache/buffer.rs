//! Instant-vector operator buffering used by split ranges and cache extents.
//!
//! Mirrors operators.InstantVectorOperatorBuffer for the access pattern needed
//! by splitandcache: series are read in output order and may be skipped.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::operators::operator_util::put_instant_vector_series_data;
use crate::types::data::InstantVectorSeriesData;
use crate::types::operator::{
    Error, InstantVectorOperator, Operator, OperatorEvaluationStats, PrepareParams,
};
use crate::types::Annotations;

pub struct InstantVectorBuffer {
    source: Box<dyn InstantVectorOperator>,
    next_index_to_read: usize,
    last_series_index_used: usize,
    tracker: Arc<MemoryConsumptionTracker>,
    buffer: Vec<Option<InstantVectorSeriesData>>,
}

impl InstantVectorBuffer {
    pub fn new(
        source: Box<dyn InstantVectorOperator>,
        last_series_index_used: usize,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            source,
            next_index_to_read: 0,
            last_series_index_used,
            tracker,
            buffer: Vec::new(),
        }
    }

    pub fn get_series(
        &mut self,
        series_indices: &[usize],
    ) -> Result<Vec<InstantVectorSeriesData>, Error> {
        let mut output = Vec::with_capacity(series_indices.len());
        for &series_index in series_indices {
            output.push(self.get_single_series(series_index)?);
        }
        if self.next_index_to_read > self.last_series_index_used {
            self.source.finished_reading()?;
        }
        Ok(output)
    }

    fn get_single_series(&mut self, series_index: usize) -> Result<InstantVectorSeriesData, Error> {
        while series_index > self.next_index_to_read {
            let data = self.source.next_series()?;
            if self.buffer.len() <= self.next_index_to_read {
                self.buffer
                    .resize_with(self.next_index_to_read + 1, || None);
            }
            self.buffer[self.next_index_to_read] = Some(data);
            self.next_index_to_read += 1;
        }

        if series_index == self.next_index_to_read {
            self.next_index_to_read += 1;
            return self.source.next_series();
        }

        Ok(self
            .buffer
            .get_mut(series_index)
            .and_then(Option::take)
            .unwrap_or_default())
    }

    pub fn source(&self) -> &dyn InstantVectorOperator {
        self.source.as_ref()
    }

    pub fn source_mut(&mut self) -> &mut dyn InstantVectorOperator {
        self.source.as_mut()
    }

    pub fn finished_reading(&mut self) {
        for entry in &mut self.buffer {
            if let Some(data) = entry.take() {
                put_instant_vector_series_data(data, &self.tracker);
            }
        }
        self.buffer.clear();
    }
}

impl Operator for InstantVectorBuffer {
    fn expression_position(&self) -> PositionRange {
        self.source.expression_position()
    }

    fn close(&mut self) {
        self.finished_reading();
        self.source.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.source.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.source.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        let result = self.source.finished_reading();
        self.finished_reading();
        result
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.source.finalize()
    }
}

impl Drop for InstantVectorBuffer {
    fn drop(&mut self) {
        self.finished_reading();
    }
}
