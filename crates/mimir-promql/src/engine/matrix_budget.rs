//! Ported from github.com/prometheus/prometheus/promql/matrix_budget.go
//!
//! Query-input budget accounting and cancellation checks around matrix
//! iterators. Costs are charged when storage input is consumed, while
//! cancellation flushes projected-but-not-yet-billed input.

use std::cell::{Ref, RefCell, RefMut};
use std::rc::Rc;

use mimir_tsdb::chunkenc::{FloatHistogram, Histogram};

use super::storage::{is_stale_nan, ChunkIterator, Sample, SampleValueKind};
use super::EngineError;

#[derive(Clone, Debug, Default)]
pub struct QueryBudget {
    pub enabled: bool,
    pub max_series: i64,
    pub max_samples_read: i64,
    pub series: i64,
    pub samples_read: i64,
}

impl QueryBudget {
    pub fn new(max_series: i64, max_samples_read: i64) -> Self {
        Self {
            enabled: true,
            max_series,
            max_samples_read,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct QuerySamples {
    pub peak_samples: i64,
    pub total_samples: i64,
    pub samples_read: i64,
    pub total_series: i64,
    pub samples_read_per_step: Option<Vec<i64>>,
    pub total_samples_per_step: Option<Vec<i64>>,
    pub enable_per_step_stats: bool,
    pub start_timestamp: i64,
    pub interval: i64,
}

impl QuerySamples {
    pub fn new(enable_per_step_stats: bool) -> Self {
        Self {
            enable_per_step_stats,
            ..Self::default()
        }
    }

    pub fn init_step_tracking(&mut self, start: i64, end: i64, interval: i64) {
        if !self.enable_per_step_stats {
            return;
        }
        let num_steps = ((end - start) / interval + 1).max(0) as usize;
        self.total_samples_per_step = Some(vec![0; num_steps]);
        self.samples_read_per_step = Some(vec![0; num_steps]);
        self.start_timestamp = start;
        self.interval = interval;
    }

    pub fn step_tracking_enabled(&self) -> bool {
        self.enable_per_step_stats
    }

    pub fn increment_samples_at_step(&mut self, step: usize, samples: i64) {
        self.total_samples = self.total_samples.saturating_add(samples);
        if let Some(per_step) = &mut self.total_samples_per_step {
            if let Some(slot) = per_step.get_mut(step) {
                *slot = slot.saturating_add(samples);
            }
        }
    }

    pub fn increment_samples_read_at_step(&mut self, step: usize, samples: i64) {
        self.samples_read = self.samples_read.saturating_add(samples);
        if let Some(per_step) = &mut self.samples_read_per_step {
            if let Some(slot) = per_step.get_mut(step) {
                *slot = slot.saturating_add(samples);
            }
        }
    }

    pub fn increment_samples_read_at_timestamp(&mut self, t: i64, samples: i64) {
        self.samples_read = self.samples_read.saturating_add(samples);
        if let Some(per_step) = &mut self.samples_read_per_step {
            let i = if self.interval == 0 {
                0
            } else {
                ((t - self.start_timestamp) / self.interval).max(0) as usize
            };
            if let Some(slot) = per_step.get_mut(i) {
                *slot = slot.saturating_add(samples);
            }
        }
    }

    pub fn increment_series(&mut self, n: i64) {
        self.total_series = self.total_series.saturating_add(n);
    }

    pub fn update_peak(&mut self, samples: i64) {
        self.peak_samples = self.peak_samples.max(samples);
    }
}

pub fn add_saturating_int64(a: i64, b: i64) -> i64 {
    if a > i64::MAX - b {
        i64::MAX
    } else {
        a + b
    }
}

#[derive(Debug, Default)]
struct EvaluatorInner {
    budget: QueryBudget,
    samples_stats: QuerySamples,
    cancel: bool,
}

/// Evaluator state shared with matrix iterators, mirroring the Go evaluator's
/// pointer relationship with queryIterator.
#[derive(Clone, Debug, Default)]
pub struct Evaluator {
    inner: Rc<RefCell<EvaluatorInner>>,
}

impl Evaluator {
    pub fn new(budget: QueryBudget, samples_stats: QuerySamples) -> Self {
        Self {
            inner: Rc::new(RefCell::new(EvaluatorInner {
                budget,
                samples_stats,
                cancel: false,
            })),
        }
    }

    pub fn budget(&self) -> Ref<'_, QueryBudget> {
        Ref::map(self.inner.borrow(), |inner| &inner.budget)
    }

    pub fn budget_mut(&self) -> RefMut<'_, QueryBudget> {
        RefMut::map(self.inner.borrow_mut(), |inner| &mut inner.budget)
    }

    pub fn samples_stats(&self) -> Ref<'_, QuerySamples> {
        Ref::map(self.inner.borrow(), |inner| &inner.samples_stats)
    }

    pub fn samples_stats_mut(&self) -> RefMut<'_, QuerySamples> {
        RefMut::map(self.inner.borrow_mut(), |inner| &mut inner.samples_stats)
    }

    pub fn cancel(&self) {
        self.inner.borrow_mut().cancel = true;
    }

    pub fn cancelled(&self) -> bool {
        self.inner.borrow().cancel
    }

    pub fn check_context_state(&self) -> Result<(), EngineError> {
        if self.cancelled() {
            Err(EngineError::QueryCanceled)
        } else {
            Ok(())
        }
    }

    pub fn consume_samples(&self, n: i64) {
        let exceeded = {
            let mut budget = self.budget_mut();
            if !budget.enabled {
                false
            } else {
                budget.samples_read = add_saturating_int64(budget.samples_read, n);
                budget.max_samples_read > 0 && budget.samples_read > budget.max_samples_read
            }
        };
        if exceeded {
            std::panic::panic_any(EngineError::TooManySamplesRead);
        }
    }

    pub fn consume_matrix_samples(&self, n: i64, step: i64) {
        if !self.budget().enabled || step < 0 {
            return;
        }
        self.samples_stats_mut()
            .increment_samples_read_at_step(step as usize, n);
        self.consume_samples(n);
    }

    pub fn new_matrix_iterator(&self, delta: i64) -> MatrixIterator {
        MatrixIterator::new(self.clone(), delta)
    }
}

fn histogram_weight(h: &FloatHistogram) -> i64 {
    ((h.size() + 8) / 16) as i64
}

#[derive(Clone)]
struct BufferedSample {
    sample: Sample,
}

/// BufferedSeriesIterator wraps an iterator with a look-back buffer.
pub struct BufferedSeriesIterator {
    inner: Box<dyn ChunkIterator>,
    buf: Vec<BufferedSample>,
    delta: i64,
    last_time: i64,
    value_type: SampleValueKind,
}

impl BufferedSeriesIterator {
    pub fn new(delta: i64) -> Self {
        Self::new_with_iterator(Box::new(EmptyIterator), delta)
    }

    pub fn new_with_iterator(inner: Box<dyn ChunkIterator>, delta: i64) -> Self {
        let mut out = Self {
            inner,
            buf: Vec::new(),
            delta,
            last_time: i64::MIN,
            value_type: SampleValueKind::None,
        };
        out.reset_inner();
        out
    }

    fn reset_inner(&mut self) {
        self.last_time = i64::MIN;
        self.buf.clear();
        self.value_type = self.inner.next();
    }

    pub fn reset(&mut self, inner: Box<dyn ChunkIterator>) {
        self.inner = inner;
        self.reset_inner();
    }

    pub fn reduce_delta(&mut self, delta: i64) -> bool {
        if delta > self.delta {
            return false;
        }
        self.delta = delta;
        self.buf.retain(|s| s.sample.t > self.last_time - delta);
        true
    }

    fn current(&self) -> Sample {
        self.inner.at()
    }

    fn current_time(&self) -> i64 {
        self.inner.at_t()
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> SampleValueKind {
        if self.value_type == SampleValueKind::None {
            return SampleValueKind::None;
        }
        self.buf.push(BufferedSample {
            sample: self.current(),
        });
        let cutoff = self.last_time.saturating_sub(self.delta);
        self.buf.retain(|s| s.sample.t > cutoff);
        self.value_type = self.inner.next();
        if self.value_type != SampleValueKind::None {
            self.last_time = self.current_time();
        }
        self.value_type
    }

    pub fn seek(&mut self, t: i64) -> SampleValueKind {
        let t0 = t.saturating_sub(self.delta);
        if self.value_type != SampleValueKind::None && t0 > self.last_time {
            self.buf.clear();
            self.value_type = self.inner.seek(t0);
            if self.value_type == SampleValueKind::None {
                return SampleValueKind::None;
            }
            self.last_time = self.current_time();
        }
        if self.last_time >= t {
            return self.value_type;
        }
        loop {
            self.value_type = self.next();
            if self.value_type == SampleValueKind::None || self.last_time >= t {
                return self.value_type;
            }
        }
    }

    pub fn at(&self) -> Sample {
        self.current()
    }

    pub fn at_float_histogram(&self) -> Option<FloatHistogram> {
        self.inner.at_float_histogram()
    }

    pub fn at_histogram(&self) -> Option<Histogram> {
        self.inner.at_histogram()
    }

    pub fn err(&self) -> Option<String> {
        self.inner.err()
    }

    pub fn buffer(&self) -> SampleRingIterator {
        SampleRingIterator {
            samples: self.buf.clone(),
            index: -1,
            current: None,
        }
    }
}

pub struct SampleRingIterator {
    samples: Vec<BufferedSample>,
    index: isize,
    current: Option<Sample>,
}

impl SampleRingIterator {
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> SampleValueKind {
        self.index += 1;
        if self.index < 0 || self.index as usize >= self.samples.len() {
            self.current = None;
            return SampleValueKind::None;
        }
        let sample = self.samples[self.index as usize].sample.clone();
        let kind = sample.kind();
        self.current = Some(sample);
        kind
    }

    pub fn at(&self) -> Sample {
        self.current.clone().unwrap_or_default()
    }

    pub fn at_t(&self) -> i64 {
        self.current.as_ref().map(|s| s.t).unwrap_or(0)
    }

    pub fn at_st(&self) -> i64 {
        self.current.as_ref().map(|s| s.st).unwrap_or(0)
    }

    pub fn at_float_histogram(&self) -> Option<FloatHistogram> {
        self.current.as_ref().and_then(|s| s.fh.clone())
    }

    pub fn at_histogram(&self) -> Option<Histogram> {
        self.current.as_ref().and_then(|s| s.h.clone())
    }
}

pub struct EmptyIterator;

impl ChunkIterator for EmptyIterator {
    fn next(&mut self) -> SampleValueKind {
        SampleValueKind::None
    }

    fn seek(&mut self, _t: i64) -> SampleValueKind {
        SampleValueKind::None
    }

    fn at(&self) -> Sample {
        Sample::default()
    }
}

#[derive(Debug)]
struct GuardState {
    ev: Evaluator,
    ctx_cancelled: bool,
    mint_floats: i64,
    mint_histograms: i64,
    maxt: i64,
    step: i64,
    pending: i64,
    read_base: i64,
    project: bool,
}

impl GuardState {
    fn begin_frame(&mut self, step: i64) {
        self.step = step;
        self.pending = 0;
        self.project = false;
        self.read_base = self.ev.budget().samples_read;
    }

    fn flush_pending(&mut self) {
        if self.step < 0 {
            return;
        }
        let n = add_saturating_int64(self.read_base, self.pending) - self.ev.budget().samples_read;
        if n > 0 {
            self.ev.consume_matrix_samples(n, self.step);
        }
    }

    fn check_context_and_flush(&mut self) {
        if self.ctx_cancelled || self.ev.cancelled() {
            self.flush_pending();
            std::panic::panic_any(EngineError::QueryCanceled);
        }
    }

    fn observe(&mut self, t: i64, mint: i64, n: i64) {
        if t <= mint || t > self.maxt {
            return;
        }
        self.pending = add_saturating_int64(self.pending, n);
        let max = self.ev.budget().max_samples_read;
        if max > 0 && add_saturating_int64(self.read_base, self.pending) > max {
            self.flush_pending();
        }
    }
}

pub struct GuardIterator {
    state: Rc<RefCell<GuardState>>,
    inner: Box<dyn ChunkIterator>,
}

impl ChunkIterator for GuardIterator {
    fn next(&mut self) -> SampleValueKind {
        {
            let mut state = self.state.borrow_mut();
            state.check_context_and_flush();
        }
        let out = self.inner.next();
        let mut state = self.state.borrow_mut();
        state.check_context_and_flush();
        out
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        {
            let mut state = self.state.borrow_mut();
            state.check_context_and_flush();
        }
        let out = self.inner.seek(t);
        let mut state = self.state.borrow_mut();
        state.check_context_and_flush();
        out
    }

    fn at_t(&self) -> i64 {
        self.inner.at_t()
    }

    fn at(&self) -> Sample {
        let sample = self.inner.at();
        let mut state = self.state.borrow_mut();
        if state.project && !is_stale_nan(sample.f) {
            let mint = state.mint_floats;
            state.observe(sample.t, mint, 1);
        }
        sample
    }

    fn at_float_histogram(&self) -> Option<FloatHistogram> {
        let h = self.inner.at_float_histogram();
        if let Some(h) = &h {
            let mut state = self.state.borrow_mut();
            if state.project && !is_stale_nan(h.sum) {
                let mint = state.mint_histograms;
                let maxt = state.maxt;
                let sample = self.inner.at();
                if sample.t > mint && sample.t <= maxt {
                    state.observe(sample.t, mint, histogram_weight(h));
                }
            }
        }
        h
    }

    fn at_histogram(&self) -> Option<Histogram> {
        let h = self.inner.at_histogram();
        if let Some(h) = &h {
            let mut state = self.state.borrow_mut();
            if state.project && !is_stale_nan(h.sum) {
                let mint = state.mint_histograms;
                let maxt = state.maxt;
                let sample = self.inner.at();
                if sample.t > mint && sample.t <= maxt {
                    let fh = h.to_float();
                    state.observe(sample.t, mint, histogram_weight(&fh));
                }
            }
        }
        h
    }

    fn err(&self) -> Option<String> {
        self.inner.err()
    }
}

pub type QueryIterator = GuardIterator;

/// A matrixIterator guards cancellation and input cost before its buffer grows.
pub struct MatrixIterator {
    inner: BufferedSeriesIterator,
    guard: Option<Rc<RefCell<GuardState>>>,
}

impl MatrixIterator {
    pub fn new(ev: Evaluator, delta: i64) -> Self {
        let guard = if ev.budget().enabled {
            Some(Rc::new(RefCell::new(GuardState {
                ev,
                ctx_cancelled: false,
                mint_floats: 0,
                mint_histograms: 0,
                maxt: 0,
                step: -1,
                pending: 0,
                read_base: 0,
                project: false,
            })))
        } else {
            None
        };
        Self {
            inner: BufferedSeriesIterator::new(delta),
            guard,
        }
    }

    pub fn reset(&mut self, inner: Box<dyn ChunkIterator>) {
        if let Some(state) = &self.guard {
            let mut state_ref = state.borrow_mut();
            state_ref.begin_frame(-1);
            let guard = GuardIterator {
                state: state.clone(),
                inner,
            };
            drop(state_ref);
            self.inner.reset(Box::new(guard));
        } else {
            self.inner.reset(inner);
        }
    }

    pub fn begin_frame(&mut self, step: i64) {
        if let Some(state) = &self.guard {
            let mut state = state.borrow_mut();
            state.ctx_cancelled = false;
            state.begin_frame(step);
            state.check_context_and_flush();
        }
    }

    pub fn check_context(&mut self) {
        if let Some(state) = &self.guard {
            state.borrow_mut().check_context_and_flush();
        }
    }

    pub fn seek(&mut self, mint_floats: i64, mint_histograms: i64, maxt: i64) -> SampleValueKind {
        if let Some(state) = &self.guard {
            {
                let mut state = state.borrow_mut();
                state.mint_floats = mint_floats;
                state.mint_histograms = mint_histograms;
                state.maxt = maxt;
                state.project = state.step >= 0;
            }
            let out = self.inner.seek(maxt);
            state.borrow_mut().project = false;
            out
        } else {
            self.inner.seek(maxt)
        }
    }

    pub fn buffer(&self) -> SampleRingIterator {
        self.inner.buffer()
    }
}
