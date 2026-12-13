//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/operator_buffer.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{Error, InstantVectorOperator, InstantVectorSeriesData};

use super::operator_util::put_instant_vector_series_data;

pub struct InstantVectorOperatorBuffer {
    source: Box<dyn InstantVectorOperator>,
    next_index_to_read: usize,
    series_used: Option<Vec<bool>>,
    last_series_index_used: usize,
    tracker: Arc<MemoryConsumptionTracker>,
    buffer: Vec<Option<InstantVectorSeriesData>>,
    output: Vec<InstantVectorSeriesData>,
}

impl InstantVectorOperatorBuffer {
    pub fn new(
        source: Box<dyn InstantVectorOperator>,
        series_used: Option<Vec<bool>>,
        last_series_index_used: usize,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            source,
            next_index_to_read: 0,
            series_used,
            last_series_index_used,
            tracker,
            buffer: Vec::new(),
            output: Vec::new(),
        }
    }

    pub fn get_series(
        &mut self,
        series_indices: &[usize],
    ) -> Result<Vec<InstantVectorSeriesData>, Error> {
        self.output.clear();
        self.output.reserve(series_indices.len());
        for &series_index in series_indices {
            let data = self.get_single_series(series_index)?;
            self.output.push(data);
        }

        if self.next_index_to_read > self.last_series_index_used {
            self.source.finished_reading()?;
        }

        Ok(std::mem::take(&mut self.output))
    }

    fn get_single_series(&mut self, series_index: usize) -> Result<InstantVectorSeriesData, Error> {
        while series_index > self.next_index_to_read {
            let data = self.source.next_series()?;
            if self
                .series_used
                .as_ref()
                .is_none_or(|used| used.get(self.next_index_to_read).copied().unwrap_or(false))
            {
                if self.buffer.len() <= self.next_index_to_read {
                    self.buffer
                        .resize_with(self.next_index_to_read + 1, || None);
                }
                self.buffer[self.next_index_to_read] = Some(data);
            } else {
                put_instant_vector_series_data(data, &self.tracker);
            }
            self.next_index_to_read += 1;
        }

        if series_index == self.next_index_to_read {
            self.next_index_to_read += 1;
            return self.source.next_series();
        }

        if let Some(slot) = self.buffer.get_mut(series_index) {
            if let Some(data) = slot.take() {
                return Ok(data);
            }
        }
        Ok(InstantVectorSeriesData::default())
    }

    pub fn source_mut(&mut self) -> &mut dyn InstantVectorOperator {
        self.source.as_mut()
    }

    pub fn buffered_series_count(&self) -> usize {
        self.buffer.iter().filter(|entry| entry.is_some()).count()
    }

    pub fn finished_reading(&mut self) {
        for entry in &mut self.buffer {
            if let Some(data) = entry.take() {
                put_instant_vector_series_data(data, &self.tracker);
            }
        }
        self.buffer.clear();
        self.output.clear();
        self.series_used = None;
    }
}

impl Drop for InstantVectorOperatorBuffer {
    fn drop(&mut self) {
        self.finished_reading();
    }
}
