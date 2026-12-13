//! Ported from instant_vector_operator.go.

use std::sync::{Arc, Mutex, MutexGuard};

use crate::optimize::plan::commonsubexpressionelimination::operators::{
    apply_filtering, clone_instant_data, model_matcher_to_types, release_instant_data,
    release_metadata, Subset,
};
use crate::optimize::plan::commonsubexpressionelimination::series_data_ring_buffer::SeriesDataRingBuffer;
use crate::optimize::plan::model::LabelMatcher;
use crate::types::annotations::Annotations;
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{
    Error, InstantVectorOperator, Operator, PrepareParams, SeriesOperator,
};
use crate::types::stats::OperatorEvaluationStats;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

pub struct SharedSeriesDataRingBuffer<T> {
    inner: Arc<Mutex<SeriesDataRingBuffer<T>>>,
}

impl<T> Clone for SharedSeriesDataRingBuffer<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Clone + Default> SharedSeriesDataRingBuffer<T> {
    fn lock(&self) -> Result<MutexGuard<'_, SeriesDataRingBuffer<T>>, Error> {
        self.inner
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))
    }

    pub fn size(&self) -> usize {
        self.lock().map(|buffer| buffer.size()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.size() == 0
    }
}

pub(crate) struct ConsumerState {
    pub subset: Subset,
    pub next_unfiltered_series_index: usize,
    pub closed: bool,
    pub finished_reading_called: bool,
    pub finalized: bool,
}

impl ConsumerState {
    fn new() -> Self {
        Self {
            subset: Subset::default(),
            next_unfiltered_series_index: 0,
            closed: false,
            finished_reading_called: false,
            finalized: false,
        }
    }

    fn advance_to_next_unfiltered_series(&mut self) {
        self.next_unfiltered_series_index += 1;
        while self.next_unfiltered_series_index < self.subset.unfiltered_series_bitmap.len()
            && !self.should_return_unfiltered_series(self.next_unfiltered_series_index)
        {
            self.next_unfiltered_series_index += 1;
        }
    }

    fn should_return_unfiltered_series(&self, index: usize) -> bool {
        if self.finished_reading_called || self.closed {
            return false;
        }
        self.subset.should_return_unfiltered_series(index)
    }
}

pub(crate) struct InstantVectorDuplicationBufferState {
    pub inner: Box<dyn InstantVectorOperator>,
    pub tracker: Arc<MemoryConsumptionTracker>,
    pub time_range: QueryTimeRange,
    pub series_metadata: Vec<SeriesMetadata>,
    pub series_metadata_count: usize,
    pub consumers: Vec<ConsumerState>,
    pub next_inner_series_index: usize,
    pub buffer: Arc<Mutex<SeriesDataRingBuffer<InstantVectorSeriesData>>>,
    pub prepare_called: bool,
    pub after_prepare_called: bool,
    pub stats: Option<OperatorEvaluationStats>,
    pub annotations: Option<Annotations>,
}

impl InstantVectorDuplicationBufferState {
    fn any_consumer_will_read(&self, unfiltered_series_index: usize) -> bool {
        self.consumers.iter().any(|consumer| {
            if consumer.next_unfiltered_series_index > unfiltered_series_index {
                return false;
            }
            consumer.should_return_unfiltered_series(unfiltered_series_index)
        })
    }

    fn earliest_series_index_still_to_return(&self) -> usize {
        let mut index = usize::MAX;
        for consumer in &self.consumers {
            if consumer.finished_reading_called {
                continue;
            }
            index = index.min(consumer.next_unfiltered_series_index);
        }
        index
    }

    fn all_open_consumers_have_no_filters(&self) -> bool {
        self.consumers
            .iter()
            .filter(|consumer| !consumer.finished_reading_called)
            .all(|consumer| !consumer.subset.applicable())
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

    fn release_all_buffered_data(&mut self) {
        release_metadata(&mut self.series_metadata, &self.tracker);
        let mut buffer = match self.buffer.lock() {
            Ok(buffer) => buffer,
            Err(_) => return,
        };
        while buffer.size() > 0 {
            let data = buffer.remove_first_or_default();
            release_instant_data(data, &self.tracker);
        }
    }

    fn release_buffered_data(&mut self, consumer_index: usize) {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return;
        };
        if consumer.finished_reading_called {
            return;
        }
        consumer.finished_reading_called = true;

        if self.all_consumers_finished_reading() {
            self.release_all_buffered_data();
            for consumer in &mut self.consumers {
                consumer.subset.close(&self.tracker);
            }
            return;
        }

        let buffer_empty = self
            .buffer
            .lock()
            .map(|buffer| buffer.size() == 0)
            .unwrap_or(true);
        if buffer_empty {
            if let Some(consumer) = self.consumers.get_mut(consumer_index) {
                consumer.subset.close(&self.tracker);
            }
            return;
        }

        let earliest = self.earliest_series_index_still_to_return();
        let all_open_without_filters = self.all_open_consumers_have_no_filters();
        let mut last_index_to_check = self.next_inner_series_index.saturating_sub(1);
        if all_open_without_filters {
            last_index_to_check = earliest.saturating_sub(1);
        }

        while let Some(consumer) = self.consumers.get(consumer_index) {
            let (buffer_size, next_index) = match self.buffer.lock() {
                Ok(buffer) => (buffer.size(), consumer.next_unfiltered_series_index),
                Err(_) => break,
            };
            if buffer_size == 0 || next_index > last_index_to_check {
                break;
            }

            let this_series_index = next_index;
            if let Some(consumer) = self.consumers.get_mut(consumer_index) {
                consumer.next_unfiltered_series_index += 1;
            }

            if this_series_index < earliest {
                if let Ok(mut buffer) = self.buffer.lock() {
                    let (data, present) = buffer.remove_if_present(this_series_index as i64);
                    if present {
                        release_instant_data(data, &self.tracker);
                    }
                }
                continue;
            }

            let consumer_has_filters = self
                .consumers
                .get(consumer_index)
                .is_some_and(|consumer| consumer.subset.applicable());
            let consumer_needs_series =
                self.consumers.get(consumer_index).is_some_and(|consumer| {
                    consumer
                        .subset
                        .unfiltered_series_bitmap
                        .get(this_series_index)
                        .copied()
                        .unwrap_or(false)
                });
            if consumer_has_filters && !consumer_needs_series {
                continue;
            }

            if !self.any_consumer_will_read(this_series_index) {
                if let Ok(mut buffer) = self.buffer.lock() {
                    let (data, present) = buffer.remove_if_present(this_series_index as i64);
                    if present {
                        release_instant_data(data, &self.tracker);
                    }
                }
            }
        }

        if let Some(consumer) = self.consumers.get_mut(consumer_index) {
            consumer.subset.close(&self.tracker);
        }
    }
}
pub struct InstantVectorDuplicationBuffer {
    state: Arc<Mutex<InstantVectorDuplicationBufferState>>,
}

impl InstantVectorDuplicationBuffer {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
    ) -> Self {
        let state = InstantVectorDuplicationBufferState {
            inner,
            tracker,
            time_range,
            series_metadata: Vec::new(),
            series_metadata_count: 0,
            consumers: Vec::new(),
            next_inner_series_index: 0,
            buffer: Arc::new(Mutex::new(SeriesDataRingBuffer::new())),
            prepare_called: false,
            after_prepare_called: false,
            stats: None,
            annotations: None,
        };
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    pub fn add_consumer(&self) -> InstantVectorDuplicationConsumer {
        let index = self
            .state
            .lock()
            .map(|mut state| {
                let index = state.consumers.len();
                state.consumers.push(ConsumerState::new());
                index
            })
            .unwrap_or(usize::MAX);
        InstantVectorDuplicationConsumer {
            state: Arc::clone(&self.state),
            index,
        }
    }

    pub fn buffer_size(&self) -> usize {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.buffer.lock().ok().map(|buffer| buffer.size()))
            .unwrap_or(0)
    }

    pub fn buffer_capacity(&self) -> usize {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.buffer.lock().ok().map(|buffer| buffer.capacity()))
            .unwrap_or(0)
    }
}

#[derive(Clone)]
pub struct InstantVectorDuplicationConsumer {
    state: Arc<Mutex<InstantVectorDuplicationBufferState>>,
    index: usize,
}

impl InstantVectorDuplicationConsumer {
    pub fn set_filters(&mut self, filters: Vec<LabelMatcher>, subset_index: usize) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(consumer) = state.consumers.get_mut(self.index) {
                consumer.subset.filters = filters;
                consumer.subset.subset_index = subset_index;
            }
        }
    }

    pub fn set_filters_from_prometheus(
        &mut self,
        filters: &[mimir_tsdb::matcher::LabelMatcher],
        subset_index: usize,
    ) {
        let filters = filters
            .iter()
            .map(|matcher| {
                let match_type = match matcher.match_type {
                    mimir_tsdb::matcher::MatchType::Equal => {
                        crate::optimize::plan::model::MatcherType::Equal
                    }
                    mimir_tsdb::matcher::MatchType::NotEqual => {
                        crate::optimize::plan::model::MatcherType::NotEqual
                    }
                    mimir_tsdb::matcher::MatchType::RegexMatch => {
                        crate::optimize::plan::model::MatcherType::Regexp
                    }
                    mimir_tsdb::matcher::MatchType::RegexNotMatch => {
                        crate::optimize::plan::model::MatcherType::NotRegexp
                    }
                };
                LabelMatcher::new(matcher.name.clone(), match_type, matcher.value.clone())
            })
            .collect();
        self.set_filters(filters, subset_index);
    }

    pub fn series_metadata(
        &self,
        matchers: &[crate::types::Matcher],
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        state.series_metadata(matchers, self.index)
    }

    pub fn next_series(&self) -> Result<InstantVectorSeriesData, Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        state.next_series(self.index)
    }

    pub fn finished_reading(&self) -> Result<(), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if state
            .consumers
            .get(self.index)
            .is_some_and(|consumer| consumer.finished_reading_called)
        {
            return Ok(());
        }
        state.release_buffered_data(self.index);
        if !state.all_consumers_finished_reading() {
            return Ok(());
        }
        state.inner.finished_reading()
    }

    pub fn close(&self) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let Some(consumer) = state.consumers.get(self.index) else {
            return;
        };
        if consumer.closed {
            return;
        }
        state.release_buffered_data(self.index);
        if let Some(consumer) = state.consumers.get_mut(self.index) {
            consumer.closed = true;
        }
        if !state.all_consumers_closed() {
            return;
        }
        state.inner.close();
        if let Some(stats) = &mut state.stats {
            stats.close();
        }
        state.stats = None;
        state.annotations = None;
    }

    pub fn finalize(&self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if !state.all_consumers_finished_reading() {
            return Err(
                "InstantVectorDuplicationBuffer: cannot finalize when one or more consumers have not had FinishedReading called"
                    .into(),
            );
        }
        if state
            .consumers
            .get(self.index)
            .is_some_and(|consumer| consumer.finalized)
        {
            return Err(
                "InstantVectorDuplicationBuffer: cannot finalize the same consumer twice".into(),
            );
        }

        if state.stats.is_none() {
            let (stats, annotations) = state.inner.finalize()?;
            state.stats = Some(stats);
            state.annotations = Some(annotations);
        }

        if let Some(consumer) = state.consumers.get_mut(self.index) {
            consumer.finalized = true;
        }
        let all_finalized = state.all_consumers_finalized();
        let subset = state
            .consumers
            .get(self.index)
            .map(|consumer| consumer.subset.clone());
        let mut stats = if all_finalized {
            state.stats.take().unwrap_or_else(|| {
                OperatorEvaluationStats::new(state.time_range, 0, Default::default())
            })
        } else {
            state
                .stats
                .as_ref()
                .map(|stats| stats.clone_stats())
                .transpose()?
                .unwrap_or_else(|| {
                    OperatorEvaluationStats::new(state.time_range, 0, Default::default())
                })
        };
        let annotations = if all_finalized {
            state.annotations.take().unwrap_or_default()
        } else {
            state.annotations.clone().unwrap_or_default()
        };
        if let Some(subset) = subset {
            if subset.applicable() {
                if !stats.has_subsets() {
                    stats.close();
                    return Ok((
                        OperatorEvaluationStats::new(state.time_range, 0, Default::default()),
                        annotations,
                    ));
                }
                stats.use_subset(subset.subset_index);
            } else {
                stats.remove_all_subsets();
            }
        }
        Ok((stats, annotations))
    }
}

impl Operator for InstantVectorDuplicationConsumer {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        self.state
            .lock()
            .ok()
            .map(|state| state.inner.expression_position())
            .unwrap_or_default()
    }

    fn close(&mut self) {
        InstantVectorDuplicationConsumer::close(self);
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if state.prepare_called {
            return Ok(());
        }
        state.prepare_called = true;
        state.inner.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if state.after_prepare_called {
            return Ok(());
        }
        state.after_prepare_called = true;
        state.inner.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        InstantVectorDuplicationConsumer::finished_reading(self)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        InstantVectorDuplicationConsumer::finalize(self)
    }
}

impl SeriesOperator for InstantVectorDuplicationConsumer {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        InstantVectorDuplicationConsumer::series_metadata(self, matchers)
    }
}

impl InstantVectorOperator for InstantVectorDuplicationConsumer {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        InstantVectorDuplicationConsumer::next_series(self)
    }
}

impl InstantVectorDuplicationBufferState {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        consumer_index: usize,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if self.series_metadata_count == 0 {
            let mut inner_matchers = matchers.to_vec();
            if self.consumers.len() == 1 {
                if let Some(consumer) = self.consumers.get(consumer_index) {
                    inner_matchers
                        .extend(consumer.subset.filters.iter().map(model_matcher_to_types));
                }
            } else {
                inner_matchers.clear();
            }
            self.series_metadata = self
                .inner
                .series_metadata(&inner_matchers, Arc::clone(&self.tracker))?;
            for consumer in &mut self.consumers {
                let next = consumer
                    .subset
                    .compute_filter_bitmap(&self.series_metadata, &self.tracker)?;
                consumer.next_unfiltered_series_index = next;
            }
        }

        self.series_metadata_count += 1;
        let is_last = self.series_metadata_count == self.consumers.len();
        let subset = self
            .consumers
            .get(consumer_index)
            .map(|consumer| consumer.subset.clone())
            .unwrap_or_default();
        if is_last && !subset.applicable() {
            return Ok(std::mem::take(&mut self.series_metadata));
        }
        let filtered = apply_filtering(&self.series_metadata, &subset, is_last, &self.tracker)?;
        if is_last {
            let tracker = Arc::clone(&self.tracker);
            let mut metadata = std::mem::take(&mut self.series_metadata);
            release_metadata(&mut metadata, &tracker);
        }
        Ok(filtered)
    }

    fn next_series(&mut self, consumer_index: usize) -> Result<InstantVectorSeriesData, Error> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err(Error::from("unknown duplication consumer"));
        };
        let this_series_index = consumer.next_unfiltered_series_index;
        consumer.advance_to_next_unfiltered_series();
        let is_last_consumer_of_series = !self.any_consumer_will_read(this_series_index);

        while self.next_inner_series_index <= this_series_index {
            let current_index = self.next_inner_series_index;
            self.next_inner_series_index += 1;
            let data = self.inner.next_series()?;

            if current_index == this_series_index {
                if is_last_consumer_of_series {
                    return Ok(data);
                }
                let result = clone_instant_data(&data, &self.tracker)?;
                if let Ok(mut buffer) = self.buffer.lock() {
                    buffer.append(data, current_index as i64);
                }
                return Ok(result);
            }

            if self.any_consumer_will_read(current_index) {
                if let Ok(mut buffer) = self.buffer.lock() {
                    buffer.append(data, current_index as i64);
                }
            } else {
                release_instant_data(data, &self.tracker);
            }
        }

        let (data, present) = {
            let mut buffer = self
                .buffer
                .lock()
                .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
            if is_last_consumer_of_series {
                buffer.remove_if_present(this_series_index as i64)
            } else {
                buffer.get_if_present(this_series_index as i64)
            }
        };
        if !present {
            return Err(Error::Eos);
        }
        if is_last_consumer_of_series {
            Ok(data)
        } else {
            clone_instant_data(&data, &self.tracker)
        }
    }
}
