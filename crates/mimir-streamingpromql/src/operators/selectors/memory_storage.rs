//! In-memory implementation of the selector storage abstraction used by tests.

use std::sync::{Arc, Mutex};

use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

use crate::types::Error;

use super::storage::{
    SelectHints, Storage, StorageQuerier, StorageSample, StorageSeries, StorageSeriesSet,
};

#[derive(Clone, Debug)]
pub struct MemorySeries {
    pub labels: Labels,
    pub samples: Vec<StorageSample>,
}

impl MemorySeries {
    pub fn new(labels: Labels, samples: Vec<StorageSample>) -> Self {
        let mut series = Self { labels, samples };
        series.apply_chunk_counter_reset_hints();
        series
    }

    fn apply_chunk_counter_reset_hints(&mut self) {
        let mut previous: Option<FloatHistogram> = None;
        let mut chunk_is_gauge = false;
        let mut in_chunk = false;
        for sample in &mut self.samples {
            let StorageSample::Histogram(point) = sample else {
                continue;
            };
            let Some(histogram) = point.h.as_mut() else {
                continue;
            };
            if histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS {
                continue;
            }
            let new_chunk =
                !in_chunk || starts_new_chunk(histogram, previous.as_ref(), chunk_is_gauge);
            if new_chunk {
                in_chunk = true;
                let h = Arc::make_mut(histogram);
                chunk_is_gauge = h.counter_reset_hint == CounterResetHint::GaugeType;
                if !chunk_is_gauge {
                    h.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                }
            } else {
                let h = Arc::make_mut(histogram);
                h.counter_reset_hint = if chunk_is_gauge {
                    CounterResetHint::GaugeType
                } else {
                    CounterResetHint::NotCounterReset
                };
            }
            previous = Some(histogram.as_ref().clone());
        }
    }

    pub fn from_floats(labels: Labels, points: Vec<(i64, f64)>) -> Self {
        Self {
            labels,
            samples: points
                .into_iter()
                .map(|(t, f)| StorageSample::Float(crate::types::FPoint::new(t, f)))
                .collect(),
        }
    }

    pub fn from_histograms(
        labels: Labels,
        points: Vec<(i64, Arc<mimir_tsdb::chunkenc::FloatHistogram>)>,
    ) -> Self {
        Self {
            labels,
            samples: points
                .into_iter()
                .map(|(t, h)| StorageSample::Histogram(crate::types::HPoint::new(t, Some(h))))
                .collect(),
        }
    }
}

impl StorageSeries for MemorySeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn samples(&self) -> &[StorageSample] {
        &self.samples
    }
}

fn starts_new_chunk(
    current: &FloatHistogram,
    previous: Option<&FloatHistogram>,
    chunk_is_gauge: bool,
) -> bool {
    let Some(previous) = previous else {
        return true;
    };
    let current_is_gauge = current.counter_reset_hint == CounterResetHint::GaugeType;
    if current_is_gauge != chunk_is_gauge {
        return true;
    }
    if current_is_gauge {
        return current.schema != previous.schema
            || current.zero_threshold != previous.zero_threshold
            || (current.uses_custom_buckets()
                && (!previous.uses_custom_buckets()
                    || current.custom_values != previous.custom_values));
    }
    if current.counter_reset_hint == CounterResetHint::CounterReset {
        return true;
    }
    if current.schema != previous.schema || current.zero_threshold != previous.zero_threshold {
        return true;
    }
    if current.uses_custom_buckets()
        && (!previous.uses_custom_buckets() || current.custom_values != previous.custom_values)
    {
        return true;
    }
    if current.count < previous.count || current.zero_count < previous.zero_count {
        return true;
    }
    let mut current_buckets = current.clone();
    let mut previous_buckets = previous.clone();
    current_buckets.counter_reset_hint = CounterResetHint::UnknownCounterReset;
    previous_buckets.counter_reset_hint = CounterResetHint::UnknownCounterReset;
    current_buckets.detect_reset(&previous_buckets)
}

#[derive(Clone, Default)]
pub struct MemoryStorage {
    pub series: Vec<Arc<dyn StorageSeries>>,
    pub calls: Arc<Mutex<Vec<SelectCall>>>,
    pub filter_by_time_range: bool,
}

#[derive(Clone, Debug)]
pub struct SelectCall {
    pub mint: i64,
    pub maxt: i64,
    pub hints: SelectHints,
    pub matchers: Vec<LabelMatcher>,
}

impl MemoryStorage {
    pub fn new(series: Vec<Arc<dyn StorageSeries>>) -> Self {
        Self {
            series,
            calls: Arc::new(Mutex::new(Vec::new())),
            filter_by_time_range: false,
        }
    }

    pub fn with_time_range_filtering(mut self) -> Self {
        self.filter_by_time_range = true;
        self
    }

    pub fn calls(&self) -> Vec<SelectCall> {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl Storage for MemoryStorage {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn StorageQuerier>, Error> {
        Ok(Box::new(MemoryQuerier {
            storage: self.clone(),
            mint,
            maxt,
        }))
    }
}

struct MemoryQuerier {
    storage: MemoryStorage,
    mint: i64,
    maxt: i64,
}

impl StorageQuerier for MemoryQuerier {
    fn select(
        &mut self,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Result<Box<dyn StorageSeriesSet>, Error> {
        if let Ok(mut calls) = self.storage.calls.lock() {
            calls.push(SelectCall {
                mint: self.mint,
                maxt: self.maxt,
                hints: hints.clone(),
                matchers: matchers.to_vec(),
            });
        }
        let series = self
            .storage
            .series
            .iter()
            .filter(|series| {
                matchers
                    .iter()
                    .all(|matcher| matcher.matches(series.labels().get(&matcher.name)))
            })
            .filter(|series| {
                !self.storage.filter_by_time_range
                    || series.samples().iter().any(|sample| {
                        sample.timestamp() >= self.mint && sample.timestamp() <= self.maxt
                    })
            })
            .cloned()
            .collect();
        let mut series: Vec<Arc<dyn StorageSeries>> = series;
        series.sort_by(|a, b| a.labels().cmp(b.labels()));
        Ok(Box::new(MemorySeriesSet {
            series,
            index: None,
        }))
    }
}

struct MemorySeriesSet {
    series: Vec<Arc<dyn StorageSeries>>,
    index: Option<usize>,
}

impl StorageSeriesSet for MemorySeriesSet {
    fn next(&mut self) -> bool {
        let next = self.index.map_or(0, |index| index + 1);
        if next >= self.series.len() {
            self.index = Some(next);
            return false;
        }
        self.index = Some(next);
        true
    }

    fn at(&self) -> Option<Arc<dyn StorageSeries>> {
        self.index.and_then(|index| self.series.get(index).cloned())
    }
}
