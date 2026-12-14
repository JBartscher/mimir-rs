//! Ported from the seriesList type in
//! pkg/streamingpromql/operators/selectors/selector.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    operator::Error,
    pool::get_series_metadata_slice,
    SeriesMetadata,
};

use super::storage::StorageSeries;

const SERIES_BATCH_SIZE: usize = 256;

struct SeriesBatch {
    series: Vec<Option<Arc<dyn StorageSeries>>>,
}

impl SeriesBatch {
    fn new() -> Self {
        Self {
            series: Vec::with_capacity(SERIES_BATCH_SIZE),
        }
    }
}

pub struct SeriesList {
    batches: Vec<SeriesBatch>,
    batch_index: usize,
    series_index_in_current_batch: usize,
    length: usize,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl SeriesList {
    pub fn new(tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            batches: vec![SeriesBatch::new()],
            batch_index: 0,
            series_index_in_current_batch: 0,
            length: 0,
            tracker,
        }
    }

    pub fn add(&mut self, series: Arc<dyn StorageSeries>) {
        if self
            .batches
            .last()
            .is_some_and(|batch| batch.series.len() == batch.series.capacity())
        {
            self.batches.push(SeriesBatch::new());
        }
        if let Some(last) = self.batches.last_mut() {
            last.series.push(Some(series));
        }
        self.length += 1;
    }

    pub fn len(&self) -> usize {
        self.length
    }

    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    pub fn to_series_metadata(&self) -> Result<Vec<SeriesMetadata>, Error> {
        let mut metadata = get_series_metadata_slice(self.length, &self.tracker)?;
        for batch in &self.batches {
            let mut batch_bytes: u64 = 0;
            for series in batch.series.iter().flatten() {
                batch_bytes += series.labels().byte_size();
                metadata.push(SeriesMetadata {
                    labels: series.labels().clone(),
                    drop_name: false,
                });
            }
            self.tracker.increase_memory_consumption_by_source(
                batch_bytes,
                mimir_proto::client::streaming::MemoryConsumptionSource::Labels,
            )?;
        }
        Ok(metadata)
    }

    pub fn pop(&mut self) -> Option<Arc<dyn StorageSeries>> {
        while self.batch_index < self.batches.len() {
            let batch = &mut self.batches[self.batch_index];
            if self.series_index_in_current_batch < batch.series.len() {
                let series = batch.series[self.series_index_in_current_batch].take();
                self.series_index_in_current_batch += 1;
                return series;
            }
            batch.series.clear();
            batch.series.shrink_to_fit();
            self.batch_index += 1;
            self.series_index_in_current_batch = 0;
        }
        None
    }

    pub fn close(&mut self) {
        self.batches.clear();
        self.batch_index = 0;
        self.series_index_in_current_batch = 0;
        self.length = 0;
    }
}

impl Drop for SeriesList {
    fn drop(&mut self) {
        self.close();
    }
}
