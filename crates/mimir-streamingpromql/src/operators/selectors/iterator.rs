//! Iterators over storage series, mirroring the behaviour of Prometheus'
//! memoized series iterator for the sample types MQE consumes.

use std::sync::Arc;

use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};

use crate::types::{FPoint, HPoint};

use super::storage::{StorageSample, StorageSeries};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueType {
    None,
    Float,
    FloatHistogram,
}

#[derive(Clone, Debug)]
pub struct PreviousValue {
    pub t: i64,
    pub f: f64,
    pub histogram: Option<Arc<FloatHistogram>>,
}

pub struct SeriesIterator {
    series: Arc<dyn StorageSeries>,
    index: isize,
    skip_histogram_buckets: bool,
    current_stats: Option<FloatHistogram>,
    last_stats: Option<FloatHistogram>,
    last_is_current: bool,
}

impl SeriesIterator {
    pub fn new(series: Arc<dyn StorageSeries>, skip_histogram_buckets: bool) -> Self {
        Self {
            series,
            index: -1,
            skip_histogram_buckets,
            current_stats: None,
            last_stats: None,
            last_is_current: false,
        }
    }

    fn sample(&self) -> Option<&StorageSample> {
        if self.index < 0 {
            return None;
        }
        self.series.samples().get(self.index as usize)
    }

    fn set_index(&mut self, index: isize) {
        self.index = index;
        self.last_is_current = false;
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> ValueType {
        self.last_is_current = false;
        self.set_index(self.index + 1);
        match self.sample() {
            None => ValueType::None,
            Some(StorageSample::Float(_)) => ValueType::Float,
            Some(StorageSample::Histogram(_)) => ValueType::FloatHistogram,
        }
    }

    pub fn seek(&mut self, timestamp: i64) -> ValueType {
        if let Some(sample) = self.sample() {
            if sample.timestamp() >= timestamp {
                self.last_is_current = false;
                return self.current_type();
            }
        }
        let samples = self.series.samples();
        let mut low = self.index.max(0) as usize;
        let mut high = samples.len();
        while low < high {
            let mid = low + (high - low) / 2;
            if samples[mid].timestamp() < timestamp {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        if low >= samples.len() {
            self.set_index(samples.len() as isize);
            return ValueType::None;
        }
        self.set_index(low as isize);
        self.current_type()
    }

    pub fn at_t(&self) -> i64 {
        self.sample().map_or(i64::MIN, StorageSample::timestamp)
    }

    pub fn at_st(&self) -> i64 {
        self.at_t()
    }

    pub fn at(&self) -> (i64, f64) {
        match self.sample() {
            Some(StorageSample::Float(FPoint { t, f })) => (*t, *f),
            Some(StorageSample::Histogram(HPoint { t, .. })) => (*t, 0.0),
            None => (i64::MIN, 0.0),
        }
    }

    pub fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        let Some(StorageSample::Histogram(point)) = self.sample() else {
            return (self.at_t(), None);
        };
        let t = point.t;
        let source = point.h.clone();
        if !self.skip_histogram_buckets {
            return (
                t,
                source.map(|histogram| Arc::new(histogram.as_ref().copy())),
            );
        }

        let Some(source) = source else {
            return (t, None);
        };
        if self.last_is_current {
            if let Some(last) = &self.last_stats {
                return (
                    t,
                    Some(Arc::new(FloatHistogram {
                        counter_reset_hint: last.counter_reset_hint,
                        schema: last.schema,
                        count: last.count,
                        sum: last.sum,
                        ..FloatHistogram::default()
                    })),
                );
            }
        }

        let mut stats = FloatHistogram {
            counter_reset_hint: source.counter_reset_hint,
            schema: source.schema,
            count: source.count,
            sum: source.sum,
            ..FloatHistogram::default()
        };

        if source.sum.to_bits() != mimir_tsdb::chunkenc::STALE_NAN_BITS {
            stats.counter_reset_hint = self.reset_hint(source.counter_reset_hint, &source);
            self.current_stats = Some(stats.clone());
            // Keep the full histogram for counter reset detection: bucket-only
            // resets are invisible once the buckets are stripped.
            let mut last = source.as_ref().clone();
            last.counter_reset_hint = stats.counter_reset_hint;
            self.last_stats = Some(last);
            self.last_is_current = true;
        } else {
            self.current_stats = Some(stats.clone());
        }

        (t, Some(Arc::new(stats)))
    }

    fn reset_hint(&self, hint: CounterResetHint, current: &FloatHistogram) -> CounterResetHint {
        if hint != CounterResetHint::UnknownCounterReset {
            return hint;
        }
        let Some(last) = &self.last_stats else {
            return CounterResetHint::UnknownCounterReset;
        };
        if current.detect_reset(last) {
            CounterResetHint::CounterReset
        } else {
            CounterResetHint::NotCounterReset
        }
    }

    pub fn current_type(&self) -> ValueType {
        match self.sample() {
            None => ValueType::None,
            Some(StorageSample::Float(_)) => ValueType::Float,
            Some(StorageSample::Histogram(_)) => ValueType::FloatHistogram,
        }
    }
}

pub struct MemoizedSeriesIterator {
    iterator: SeriesIterator,
    delta: i64,
    last_time: i64,
    value_type: ValueType,
    prev_time: i64,
    prev_value: f64,
    prev_histogram: Option<Arc<FloatHistogram>>,
}

impl MemoizedSeriesIterator {
    pub fn new(mut iterator: SeriesIterator, delta: i64) -> Self {
        let value_type = iterator.next();
        Self {
            iterator,
            delta,
            last_time: i64::MIN,
            value_type,
            prev_time: i64::MIN,
            prev_value: 0.0,
            prev_histogram: None,
        }
    }

    pub fn value_type(&self) -> ValueType {
        self.value_type
    }

    pub fn at_t(&self) -> i64 {
        self.iterator.at_t()
    }

    pub fn at(&self) -> (i64, f64) {
        self.iterator.at()
    }

    pub fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        self.iterator.at_float_histogram()
    }

    pub fn peek_prev(&self) -> Option<PreviousValue> {
        if self.prev_time == i64::MIN {
            return None;
        }
        Some(PreviousValue {
            t: self.prev_time,
            f: self.prev_value,
            histogram: self.prev_histogram.clone(),
        })
    }

    pub fn seek(&mut self, timestamp: i64) -> ValueType {
        let t0 = timestamp - self.delta;
        if self.value_type != ValueType::None && t0 > self.last_time {
            self.prev_time = i64::MIN;
            self.prev_histogram = None;
            self.value_type = self.iterator.seek(t0);
            if self.value_type == ValueType::None {
                return ValueType::None;
            }
            self.last_time = self.iterator.at_t();
        }
        if self.last_time >= timestamp {
            return self.value_type;
        }
        loop {
            let value_type = self.next();
            if value_type == ValueType::None {
                return ValueType::None;
            }
            if self.last_time >= timestamp {
                return value_type;
            }
        }
    }

    fn next(&mut self) -> ValueType {
        match self.value_type {
            ValueType::None => return ValueType::None,
            ValueType::Float => {
                let (t, f) = self.iterator.at();
                self.prev_time = t;
                self.prev_value = f;
                self.prev_histogram = None;
            }
            ValueType::FloatHistogram => {
                let (t, histogram) = self.iterator.at_float_histogram();
                self.prev_time = t;
                self.prev_value = 0.0;
                self.prev_histogram = histogram;
            }
        }

        self.value_type = self.iterator.next();
        if self.value_type != ValueType::None {
            self.last_time = self.iterator.at_t();
        }
        self.value_type
    }
}
