//! Testable generic duplication buffers.
//!
//! Ports the buffering/filtering/lifecycle semantics of
//! instant_vector_operator.go, range_vector_operator.go and scalar_operator.go.
//! The engine-specific operator adapters are wired once the planning/operator
//! traits land; this module keeps the semantics independently testable.

use crate::optimize::plan::commonsubexpressionelimination::operators::{apply_filtering, Subset};
use crate::optimize::plan::commonsubexpressionelimination::series_data_ring_buffer::SeriesDataRingBuffer;
use crate::optimize::plan::model::LabelMatcher;
use crate::types::data::SeriesMetadata;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use std::sync::Arc;

pub struct Consumer {
    pub index: usize,
    pub subset: Subset,
    pub next_unfiltered_series_index: usize,
    pub finished_reading_called: bool,
    pub finalized: bool,
    pub closed: bool,
}

impl Consumer {
    fn new(index: usize, filters: Vec<LabelMatcher>) -> Self {
        Self {
            index,
            subset: Subset {
                filters,
                ..Default::default()
            },
            next_unfiltered_series_index: 0,
            finished_reading_called: false,
            finalized: false,
            closed: false,
        }
    }

    fn advance_to_next_unfiltered_series(&mut self) {
        if self.subset.unfiltered_series_bitmap.is_empty() {
            self.next_unfiltered_series_index += 1;
            return;
        }
        self.next_unfiltered_series_index += 1;
        while self.next_unfiltered_series_index < self.subset.unfiltered_series_bitmap.len()
            && !self.subset.unfiltered_series_bitmap[self.next_unfiltered_series_index]
        {
            self.next_unfiltered_series_index += 1;
        }
    }

    fn should_return_unfiltered_series(&self, index: usize) -> bool {
        if self.finished_reading_called || self.closed {
            return false;
        }
        if !self.subset.applicable() {
            return true;
        }
        self.subset
            .unfiltered_series_bitmap
            .get(index)
            .copied()
            .unwrap_or(false)
    }
}

pub struct DuplicationBuffer<T: Clone + Default + PartialEq> {
    inner: Vec<T>,
    inner_metadata: Vec<SeriesMetadata>,
    pub consumers: Vec<Consumer>,
    next_inner_series_index: usize,
    pub buffer: SeriesDataRingBuffer<T>,
    metadata_loaded: bool,
    metadata_consumer_count: usize,
    prepare_called: bool,
    after_prepare_called: bool,
    pub inner_prepare_calls: usize,
    pub inner_after_prepare_calls: usize,
    pub inner_finished_reading_called: bool,
    pub inner_closed: bool,
    pub inner_finalize_calls: usize,
    pub stats_finalized: usize,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl<T: Clone + Default + PartialEq> DuplicationBuffer<T> {
    pub fn new(inner: Vec<T>, metadata: Vec<SeriesMetadata>) -> Self {
        Self {
            inner,
            inner_metadata: metadata,
            consumers: Vec::new(),
            next_inner_series_index: 0,
            buffer: SeriesDataRingBuffer::new(),
            metadata_loaded: false,
            metadata_consumer_count: 0,
            prepare_called: false,
            after_prepare_called: false,
            inner_prepare_calls: 0,
            inner_after_prepare_calls: 0,
            inner_finished_reading_called: false,
            inner_closed: false,
            inner_finalize_calls: 0,
            stats_finalized: 0,
            tracker: Arc::new(MemoryConsumptionTracker::unlimited()),
        }
    }

    pub fn add_consumer(&mut self, filters: Vec<LabelMatcher>) -> usize {
        let index = self.consumers.len();
        self.consumers.push(Consumer::new(index, filters));
        index
    }

    pub fn series_metadata(
        &mut self,
        consumer_index: usize,
    ) -> Result<Vec<SeriesMetadata>, String> {
        if self.metadata_consumer_count == 0 {
            let consumer_count = self.consumers.len();
            if consumer_count == 1 {
                // A sole consumer may pass its filters down to the inner selector.
            }
            self.metadata_loaded = true;
            let tracker = Arc::clone(&self.tracker);
            let metadata = self.inner_metadata.clone();
            for consumer in &mut self.consumers {
                let next = consumer
                    .subset
                    .compute_filter_bitmap(&metadata, &tracker)
                    .map_err(|error| error.to_string())?;
                consumer.next_unfiltered_series_index = next;
            }
        }
        self.metadata_consumer_count += 1;
        let is_last = self.metadata_consumer_count == self.consumers.len();
        let consumer = self
            .consumers
            .get_mut(consumer_index)
            .ok_or_else(|| "unknown consumer".to_string())?;
        let result = apply_filtering(
            &self.inner_metadata,
            &consumer.subset,
            is_last,
            &self.tracker,
        )
        .map_err(|error| error.to_string())?;
        if is_last {
            self.inner_metadata.clear();
        }
        Ok(result)
    }

    pub fn next_series(&mut self, consumer_index: usize) -> Result<Option<T>, String> {
        let this_index = self
            .consumers
            .get(consumer_index)
            .ok_or_else(|| "unknown consumer".to_string())?
            .next_unfiltered_series_index;
        if let Some(consumer) = self.consumers.get_mut(consumer_index) {
            consumer.advance_to_next_unfiltered_series();
        }
        let is_last_consumer = !self.any_consumer_will_read(this_index);

        while self.next_inner_series_index <= this_index {
            let current_index = self.next_inner_series_index;
            self.next_inner_series_index += 1;
            let Some(data) = self.inner.get(current_index).cloned() else {
                return Ok(None);
            };
            if current_index == this_index {
                if is_last_consumer {
                    return Ok(Some(data));
                }
                self.buffer.append(data.clone(), current_index as i64);
                return Ok(Some(data));
            }
            if self.any_consumer_will_read(current_index) {
                self.buffer.append(data, current_index as i64);
            }
        }

        if is_last_consumer {
            let (data, found) = self.buffer.remove_if_present(this_index as i64);
            return Ok(found.then_some(data));
        }
        let (data, found) = self.buffer.get_if_present(this_index as i64);
        Ok(found.then_some(data))
    }

    fn any_consumer_will_read(&self, unfiltered_index: usize) -> bool {
        self.consumers.iter().any(|consumer| {
            if consumer.next_unfiltered_series_index > unfiltered_index {
                return false;
            }
            consumer.should_return_unfiltered_series(unfiltered_index)
        })
    }

    pub fn finished_reading(&mut self, consumer_index: usize) -> Result<(), String> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err("unknown consumer".into());
        };
        if consumer.finished_reading_called {
            return Ok(());
        }
        consumer.finished_reading_called = true;
        consumer.subset.close(&self.tracker);
        self.release_buffered_data();
        if self.all_consumers_finished_reading() {
            self.inner_finished_reading_called = true;
        }
        Ok(())
    }

    fn release_buffered_data(&mut self) {
        let earliest = self.earliest_series_index_still_to_return();
        if earliest == usize::MAX {
            self.buffer = SeriesDataRingBuffer::new();
            return;
        }
        if self.buffer.size() == 0 {
            return;
        }
        while self.buffer.size() > 0 {
            let first = self.buffer.first_element_index();
            if first as usize >= earliest {
                break;
            }
            let (_, found) = self.buffer.remove_if_present(first);
            if !found {
                break;
            }
        }
    }

    fn earliest_series_index_still_to_return(&self) -> usize {
        let mut idx = usize::MAX;
        for consumer in &self.consumers {
            if consumer.finished_reading_called || consumer.closed {
                continue;
            }
            idx = idx.min(consumer.next_unfiltered_series_index);
        }
        idx
    }

    fn all_consumers_finished_reading(&self) -> bool {
        self.consumers
            .iter()
            .all(|consumer| consumer.finished_reading_called)
    }

    fn all_consumers_closed(&self) -> bool {
        self.consumers.iter().all(|consumer| consumer.closed)
    }

    fn all_consumers_finalized(&self) -> bool {
        self.consumers.iter().all(|consumer| consumer.finalized)
    }

    pub fn close(&mut self, consumer_index: usize) -> Result<(), String> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err("unknown consumer".into());
        };
        if consumer.closed {
            return Ok(());
        }
        consumer.closed = true;
        self.release_buffered_data();
        if self.all_consumers_closed() {
            self.inner_closed = true;
        }
        Ok(())
    }

    pub fn finalize(&mut self, consumer_index: usize) -> Result<(), String> {
        if !self.all_consumers_finished_reading() {
            return Err(
                "ScalarDuplicationBuffer: cannot finalize when one or more consumers have not had FinishedReading called"
                    .into(),
            );
        }
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err("unknown consumer".into());
        };
        if consumer.finalized {
            return Err("ScalarDuplicationBuffer: cannot finalize the same consumer twice".into());
        }
        if self.inner_finalize_calls == 0 {
            self.inner_finalize_calls = 1;
        }
        consumer.finalized = true;
        self.stats_finalized += 1;
        if self.all_consumers_finalized() {
            self.stats_finalized = 0;
        }
        Ok(())
    }

    pub fn prepare(&mut self) {
        if self.prepare_called {
            return;
        }
        self.prepare_called = true;
        self.inner_prepare_calls += 1;
    }

    pub fn after_prepare(&mut self) {
        if self.after_prepare_called {
            return;
        }
        self.after_prepare_called = true;
        self.inner_after_prepare_calls += 1;
    }
}

pub struct ScalarDuplicationBuffer<T: Clone + Default + PartialEq> {
    inner: Option<T>,
    inner_read: bool,
    pub values: Option<T>,
    consumers: Vec<Consumer>,
    read_consumer_count: usize,
    prepare_called: bool,
    after_prepare_called: bool,
    pub inner_prepare_calls: usize,
    pub inner_after_prepare_calls: usize,
    pub inner_finished_reading_called: bool,
    pub inner_closed: bool,
    pub inner_finalize_calls: usize,
}

impl<T: Clone + Default + PartialEq> ScalarDuplicationBuffer<T> {
    pub fn new(inner: T) -> Self {
        Self {
            inner: Some(inner),
            inner_read: false,
            values: None,
            consumers: Vec::new(),
            read_consumer_count: 0,
            prepare_called: false,
            after_prepare_called: false,
            inner_prepare_calls: 0,
            inner_after_prepare_calls: 0,
            inner_finished_reading_called: false,
            inner_closed: false,
            inner_finalize_calls: 0,
        }
    }

    pub fn add_consumer(&mut self) -> usize {
        let index = self.consumers.len();
        self.consumers.push(Consumer::new(index, Vec::new()));
        index
    }

    pub fn get_values(&mut self, consumer_index: usize) -> Result<T, String> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err("unknown consumer".into());
        };
        if consumer.next_unfiltered_series_index > 0 {
            return Err(
                "ScalarDuplicationBuffer: cannot read values for the same consumer multiple times"
                    .into(),
            );
        }
        if !self.inner_read {
            let Some(inner) = self.inner.take() else {
                return Err("ScalarDuplicationBuffer: inner value unavailable".into());
            };
            self.values = Some(inner);
            self.inner_read = true;
        }
        consumer.next_unfiltered_series_index = 1;
        self.read_consumer_count += 1;
        let values = self.values.clone().unwrap_or_default();
        if self.read_consumer_count == self.consumers.len() {
            self.values = None;
            return Ok(values);
        }
        Ok(values)
    }

    pub fn prepare(&mut self) {
        if self.prepare_called {
            return;
        }
        self.prepare_called = true;
        self.inner_prepare_calls += 1;
    }

    pub fn after_prepare(&mut self) {
        if self.after_prepare_called {
            return;
        }
        self.after_prepare_called = true;
        self.inner_after_prepare_calls += 1;
    }

    pub fn finished_reading(&mut self, consumer_index: usize) -> Result<(), String> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err("unknown consumer".into());
        };
        if consumer.finished_reading_called {
            return Ok(());
        }
        consumer.finished_reading_called = true;
        if self.all_consumers_finished_reading() {
            self.inner_finished_reading_called = true;
        }
        Ok(())
    }

    pub fn close(&mut self, consumer_index: usize) -> Result<(), String> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err("unknown consumer".into());
        };
        if consumer.closed {
            return Ok(());
        }
        consumer.closed = true;
        if self.all_consumers_closed() {
            self.inner_closed = true;
        }
        Ok(())
    }

    pub fn finalize(&mut self, consumer_index: usize) -> Result<(), String> {
        if !self.all_consumers_finished_reading() {
            return Err(
                "ScalarDuplicationBuffer: cannot finalize when one or more consumers have not had FinishedReading called"
                    .into(),
            );
        }
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err("unknown consumer".into());
        };
        if consumer.finalized {
            return Err("ScalarDuplicationBuffer: cannot finalize the same consumer twice".into());
        }
        if self.inner_finalize_calls == 0 {
            self.inner_finalize_calls = 1;
        }
        consumer.finalized = true;
        Ok(())
    }

    fn all_consumers_finished_reading(&self) -> bool {
        self.consumers
            .iter()
            .all(|consumer| consumer.finished_reading_called)
    }

    fn all_consumers_closed(&self) -> bool {
        self.consumers.iter().all(|consumer| consumer.closed)
    }
}
