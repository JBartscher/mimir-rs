//! Ported from scalar_operator.go.

use std::sync::{Arc, Mutex};

use crate::optimize::plan::model::LabelMatcher;
use crate::types::annotations::Annotations;
use crate::types::data::ScalarData;
use crate::types::operator::{Error, Operator, PrepareParams, ScalarOperator};
use crate::types::pool::{get_fpoint_slice, put_fpoint_slice};
use crate::types::stats::OperatorEvaluationStats;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

pub(crate) struct ScalarConsumerState {
    pub read: bool,
    pub closed: bool,
    pub finished_reading_called: bool,
    pub finalized: bool,
    pub filters: Vec<LabelMatcher>,
}

impl ScalarConsumerState {
    fn new() -> Self {
        Self {
            read: false,
            closed: false,
            finished_reading_called: false,
            finalized: false,
            filters: Vec::new(),
        }
    }
}

pub(crate) struct ScalarDuplicationBufferState {
    pub inner: Box<dyn ScalarOperator>,
    pub tracker: Arc<MemoryConsumptionTracker>,
    pub consumers: Vec<ScalarConsumerState>,
    pub values_loaded: bool,
    pub values: ScalarData,
    pub read_consumer_count: usize,
    pub prepare_called: bool,
    pub after_prepare_called: bool,
    pub stats: Option<OperatorEvaluationStats>,
    pub annotations: Option<Annotations>,
}

impl ScalarDuplicationBufferState {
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

    fn release_buffered_data(&mut self, consumer_index: usize) {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return;
        };
        if consumer.finished_reading_called {
            return;
        }
        consumer.finished_reading_called = true;
        if self.all_consumers_finished_reading() {
            put_fpoint_slice(&mut self.values.samples, &self.tracker);
        }
    }

    fn clone_values(&self) -> Result<ScalarData, Error> {
        let mut samples = get_fpoint_slice(self.values.samples.len(), &self.tracker)?;
        samples.extend_from_slice(&self.values.samples);
        Ok(ScalarData { samples })
    }

    fn get_values(&mut self, consumer_index: usize) -> Result<ScalarData, Error> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err(Error::from("unknown scalar duplication consumer"));
        };
        if consumer.read {
            return Err(
                "ScalarDuplicationBuffer: cannot read values for the same consumer multiple times"
                    .into(),
            );
        }

        if !self.values_loaded {
            self.values = self.inner.get_values()?;
            self.values_loaded = true;
        }

        if let Some(consumer) = self.consumers.get_mut(consumer_index) {
            consumer.read = true;
        }
        self.read_consumer_count += 1;

        if self.read_consumer_count == self.consumers.len() {
            let values = std::mem::take(&mut self.values);
            return Ok(values);
        }
        self.clone_values()
    }

    fn finalize(
        &mut self,
        consumer_index: usize,
    ) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        if !self.all_consumers_finished_reading() {
            return Err(
                "ScalarDuplicationBuffer: cannot finalize when one or more consumers have not had FinishedReading called"
                    .into(),
            );
        }
        if self
            .consumers
            .get(consumer_index)
            .is_some_and(|consumer| consumer.finalized)
        {
            return Err("ScalarDuplicationBuffer: cannot finalize the same consumer twice".into());
        }

        if self.stats.is_none() {
            let (stats, annotations) = self.inner.finalize()?;
            self.stats = Some(stats);
            self.annotations = Some(annotations);
        }
        if let Some(consumer) = self.consumers.get_mut(consumer_index) {
            consumer.finalized = true;
        }
        if self.all_consumers_finalized() {
            return Ok((
                self.stats.take().unwrap_or_else(|| {
                    OperatorEvaluationStats::new(
                        crate::types::QueryTimeRange::new_instant(0),
                        0,
                        Default::default(),
                    )
                }),
                self.annotations.take().unwrap_or_default(),
            ));
        }
        let stats = self
            .stats
            .as_ref()
            .map(|stats| stats.clone_stats())
            .transpose()?
            .unwrap_or_else(|| {
                OperatorEvaluationStats::new(
                    crate::types::QueryTimeRange::new_instant(0),
                    0,
                    Default::default(),
                )
            });
        Ok((stats, self.annotations.clone().unwrap_or_default()))
    }
}

pub struct ScalarDuplicationBuffer {
    state: Arc<Mutex<ScalarDuplicationBufferState>>,
}

impl ScalarDuplicationBuffer {
    pub fn new(inner: Box<dyn ScalarOperator>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            state: Arc::new(Mutex::new(ScalarDuplicationBufferState {
                inner,
                tracker,
                consumers: Vec::new(),
                values_loaded: false,
                values: ScalarData::default(),
                read_consumer_count: 0,
                prepare_called: false,
                after_prepare_called: false,
                stats: None,
                annotations: None,
            })),
        }
    }

    pub fn add_consumer(&self) -> ScalarDuplicationConsumer {
        let index = self
            .state
            .lock()
            .map(|mut state| {
                let index = state.consumers.len();
                state.consumers.push(ScalarConsumerState::new());
                index
            })
            .unwrap_or(usize::MAX);
        ScalarDuplicationConsumer {
            state: Arc::clone(&self.state),
            index,
        }
    }

    pub fn values_loaded(&self) -> bool {
        self.state
            .lock()
            .map(|state| state.values_loaded)
            .unwrap_or(false)
    }

    pub fn has_buffered_values(&self) -> bool {
        self.state
            .lock()
            .map(|state| !state.values.samples.is_empty())
            .unwrap_or(false)
    }
}

#[derive(Clone)]
pub struct ScalarDuplicationConsumer {
    state: Arc<Mutex<ScalarDuplicationBufferState>>,
    index: usize,
}

impl ScalarDuplicationConsumer {
    pub fn set_filters(&mut self, filters: Vec<LabelMatcher>, _subset_index: usize) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(consumer) = state.consumers.get_mut(self.index) {
                consumer.filters = filters;
            }
        }
    }

    pub fn get_values(&self) -> Result<ScalarData, Error> {
        self.state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?
            .get_values(self.index)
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
        self.state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?
            .finalize(self.index)
    }
}
impl Operator for ScalarDuplicationConsumer {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        self.state
            .lock()
            .ok()
            .map(|state| state.inner.expression_position())
            .unwrap_or_default()
    }

    fn close(&mut self) {
        ScalarDuplicationConsumer::close(self);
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
        ScalarDuplicationConsumer::finished_reading(self)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        ScalarDuplicationConsumer::finalize(self)
    }
}

impl ScalarOperator for ScalarDuplicationConsumer {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        ScalarDuplicationConsumer::get_values(self)
    }
}
