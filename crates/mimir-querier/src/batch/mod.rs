//! Ported from github.com/grafana/mimir/pkg/querier/batch/.
//!
//! Batch-oriented chunk iterators and deterministic merging of overlapping
//! store-gateway chunks.

use std::cmp::Ordering;

use mimir_storage::chunk::{
    Batch, EncodedChunk, Iterator as ChunkIterator, SamplePair, ValueType, BATCH_SIZE,
};
use mimir_storage::series::{Labels, SeriesIterator};

#[derive(Clone, Debug)]
pub struct ChunkSlice {
    pub from: i64,
    pub through: i64,
    pub data: Box<dyn EncodedChunk>,
}

impl ChunkSlice {
    pub fn new(from: i64, through: i64, data: Box<dyn EncodedChunk>) -> Self {
        Self {
            from,
            through,
            data,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Sample {
    Float {
        timestamp: i64,
        start_timestamp: i64,
        value: f64,
    },
    Histogram {
        timestamp: i64,
        start_timestamp: i64,
        histogram: mimir_tsdb::chunkenc::Histogram,
    },
    FloatHistogram {
        timestamp: i64,
        start_timestamp: i64,
        histogram: mimir_tsdb::chunkenc::FloatHistogram,
    },
}

impl Sample {
    fn timestamp(&self) -> i64 {
        match self {
            Self::Float { timestamp, .. }
            | Self::Histogram { timestamp, .. }
            | Self::FloatHistogram { timestamp, .. } => *timestamp,
        }
    }

    fn start_timestamp(&self) -> i64 {
        match self {
            Self::Float {
                start_timestamp, ..
            }
            | Self::Histogram {
                start_timestamp, ..
            }
            | Self::FloatHistogram {
                start_timestamp, ..
            } => *start_timestamp,
        }
    }

    fn value_type(&self) -> ValueType {
        match self {
            Self::Float { .. } => ValueType::Float,
            Self::Histogram { .. } => ValueType::Histogram,
            Self::FloatHistogram { .. } => ValueType::FloatHistogram,
        }
    }

    fn reset_counter_reset_hint_on_switch(&mut self) {
        use mimir_tsdb::chunkenc::CounterResetHint;
        match self {
            Self::Histogram { histogram, .. } => {
                if histogram.counter_reset_hint != CounterResetHint::GaugeType
                    && histogram.counter_reset_hint != CounterResetHint::UnknownCounterReset
                {
                    histogram.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                }
            }
            Self::FloatHistogram { histogram, .. } => {
                if histogram.counter_reset_hint != CounterResetHint::GaugeType
                    && histogram.counter_reset_hint != CounterResetHint::UnknownCounterReset
                {
                    histogram.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                }
            }
            Self::Float { .. } => {}
        }
    }

    /// Matches Go `decideTimestampConflict(left, right)`: returns true if `self` (left) wins over `other` (right).
    fn left_wins_over(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Float { value: left, .. }, Self::Float { value: right, .. }) => left > right,
            (
                Self::Histogram {
                    histogram: left, ..
                },
                Self::Histogram {
                    histogram: right, ..
                },
            ) => {
                if left.count == right.count {
                    left.sum > right.sum
                } else {
                    left.count > right.count
                }
            }
            (
                Self::FloatHistogram {
                    histogram: left, ..
                },
                Self::FloatHistogram {
                    histogram: right, ..
                },
            ) => {
                if left.count == right.count {
                    left.sum > right.sum
                } else {
                    left.count > right.count
                }
            }
            (Self::FloatHistogram { .. }, _) => true,
            (_, Self::FloatHistogram { .. }) => false,
            (Self::Histogram { .. }, _) => true,
            (_, Self::Histogram { .. }) => false,
        }
    }
}

fn decode_chunk(chunk: &ChunkSlice) -> Result<Vec<Sample>, String> {
    let mut iter = chunk.data.new_iterator(None);
    let mut out = Vec::new();
    loop {
        match iter.scan() {
            ValueType::None => break,
            ValueType::Float => {
                let sample = iter.value();
                out.push(Sample::Float {
                    timestamp: sample.timestamp,
                    start_timestamp: iter.at_st(),
                    value: sample.value,
                });
            }
            ValueType::Histogram => {
                let (timestamp, histogram) = iter.at_histogram();
                out.push(Sample::Histogram {
                    timestamp,
                    start_timestamp: iter.at_st(),
                    histogram,
                });
            }
            ValueType::FloatHistogram => {
                let (timestamp, histogram) = iter.at_float_histogram();
                out.push(Sample::FloatHistogram {
                    timestamp,
                    start_timestamp: iter.at_st(),
                    histogram,
                });
            }
        }
    }
    if let Some(err) = iter.err() {
        return Err(err.to_string());
    }
    Ok(out)
}

pub fn partition_chunks(chunks: &mut [ChunkSlice]) -> Vec<Vec<ChunkSlice>> {
    if chunks.is_empty() {
        return Vec::new();
    }
    if chunks.len() == 1 {
        return vec![chunks.to_vec()];
    }
    chunks.sort_by_key(|chunk| chunk.from);
    let mut groups: Vec<Vec<ChunkSlice>> = Vec::new();
    for chunk in chunks.iter() {
        let mut placed = false;
        for group in &mut groups {
            if let Some(last) = group.last() {
                if last.through < chunk.from {
                    group.push(chunk.clone());
                    placed = true;
                    break;
                }
            }
        }
        if !placed {
            groups.push(vec![chunk.clone()]);
        }
    }
    groups
}

#[derive(Clone, Debug)]
struct MergeIterator {
    samples: Vec<Sample>,
    positions: Vec<usize>,
    current: Option<Sample>,
    err: Option<String>,
}

impl MergeIterator {
    fn new(chunks: &[ChunkSlice]) -> Self {
        let mut merged = Self {
            samples: Vec::new(),
            positions: vec![0],
            current: None,
            err: None,
        };
        let groups = partition_chunks(&mut chunks.to_vec());
        let mut decoded_groups: Vec<Vec<Sample>> = Vec::with_capacity(groups.len());
        for group in &groups {
            let mut values = Vec::new();
            for chunk in group {
                match decode_chunk(chunk) {
                    Ok(chunk_samples) => values.extend(chunk_samples),
                    Err(err) => {
                        merged.err = Some(err);
                        return merged;
                    }
                }
            }
            values.sort_by_key(Sample::timestamp);
            decoded_groups.push(values);
        }
        merged.samples = merge_sample_vectors(&decoded_groups);
        merged
    }

    fn advance(&mut self) -> ValueType {
        if self.err.is_some() {
            self.current = None;
            return ValueType::None;
        }
        let Some(sample) = self.samples.get(self.positions[0]).cloned() else {
            self.current = None;
            return ValueType::None;
        };
        self.positions[0] += 1;
        self.current = Some(sample);
        self.current
            .as_ref()
            .map_or(ValueType::None, Sample::value_type)
    }

    fn seek_to(&mut self, timestamp: i64) -> ValueType {
        if self.err.is_some() {
            self.current = None;
            return ValueType::None;
        }
        if let Some(current) = &self.current {
            if current.timestamp() >= timestamp {
                return current.value_type();
            }
        }
        let start = self.positions[0].min(self.samples.len());
        let offset = self.samples[start..]
            .partition_point(|sample| sample.timestamp() < timestamp);
        self.positions[0] = start + offset;
        self.current = None;
        self.advance()
    }
}

fn merge_sample_vectors(groups: &[Vec<Sample>]) -> Vec<Sample> {
    let mut positions = vec![0_usize; groups.len()];
    let mut out: Vec<(usize, Sample)> = Vec::new();
    let mut prev_group_idx: Option<usize> = None;
    loop {
        let mut best: Option<(usize, &Sample)> = None;
        for (idx, group) in groups.iter().enumerate() {
            let Some(sample) = group.get(positions[idx]) else {
                continue;
            };
            let replace = match best {
                None => true,
                Some((_, current)) => sample.timestamp() < current.timestamp(),
            };
            if replace {
                best = Some((idx, sample));
            }
        }
        let Some((idx, sample)) = best else { break };
        positions[idx] += 1;
        if out.last().is_some_and(|(_, last)| last.timestamp() == sample.timestamp()) {
            let out_len = out.len();
            let prior_group = if out_len >= 2 {
                Some(out[out_len - 2].0)
            } else {
                None
            };
            let (last_idx, last) = &mut out[out_len - 1];
            if !last.left_wins_over(sample) {
                let mut chosen = sample.clone();
                if prior_group.is_some_and(|prev| prev != idx) {
                    chosen.reset_counter_reset_hint_on_switch();
                }
                *last = chosen;
                *last_idx = idx;
                prev_group_idx = Some(idx);
            }
            continue;
        }
        let mut chosen = sample.clone();
        if prev_group_idx.is_some_and(|prev| prev != idx) {
            chosen.reset_counter_reset_hint_on_switch();
        }
        prev_group_idx = Some(idx);
        out.push((idx, chosen));
    }
    out.into_iter().map(|(_, s)| s).collect()
}

pub struct BatchIterator {
    inner: MergeIterator,
}

impl BatchIterator {
    pub fn new(_labels: Labels, chunks: &[ChunkSlice]) -> Self {
        Self {
            inner: MergeIterator::new(chunks),
        }
    }
}

impl SeriesIterator for BatchIterator {
    fn next(&mut self) -> ValueType {
        self.inner.advance()
    }
    fn seek(&mut self, timestamp: i64) -> ValueType {
        self.inner.seek_to(timestamp)
    }
    fn at(&self) -> (i64, f64) {
        match &self.inner.current {
            Some(Sample::Float {
                timestamp, value, ..
            }) => (*timestamp, *value),
            _ => (0, 0.0),
        }
    }
    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        match &self.inner.current {
            Some(Sample::Histogram {
                timestamp,
                histogram,
                ..
            }) => (
                *timestamp,
                super::block::integer_histogram_to_prom_for_batch(histogram),
            ),
            _ => (0, Default::default()),
        }
    }
    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match &self.inner.current {
            Some(Sample::FloatHistogram {
                timestamp,
                histogram,
                ..
            }) => (
                *timestamp,
                super::block::float_histogram_to_prom_for_batch(histogram),
            ),
            Some(Sample::Histogram {
                timestamp,
                histogram,
                ..
            }) => (
                *timestamp,
                super::block::float_histogram_to_prom_for_batch(&histogram.to_float()),
            ),
            _ => (0, Default::default()),
        }
    }
    fn at_t(&self) -> i64 {
        self.inner.current.as_ref().map_or(0, Sample::timestamp)
    }
    fn at_st(&self) -> i64 {
        self.inner
            .current
            .as_ref()
            .map_or(0, Sample::start_timestamp)
    }
    fn err(&self) -> Option<String> {
        self.inner.err.clone()
    }
}

pub fn new_chunk_merge_iterator(labels: Labels, chunks: &[ChunkSlice]) -> Box<dyn SeriesIterator> {
    Box::new(BatchIterator::new(labels, chunks))
}

pub fn decide_timestamp_conflict(left: &Batch, right: &Batch) -> bool {
    let left_type = left.has_next();
    let right_type = right.has_next();
    if left_type == right_type {
        return match left_type {
            ValueType::Float => {
                let (_, l) = left.at();
                let (_, r) = right.at();
                l > r
            }
            ValueType::Histogram => {
                let Some((_, l)) = left.at_histogram() else {
                    return true;
                };
                let Some((_, r)) = right.at_histogram() else {
                    return false;
                };
                if l.count == r.count {
                    l.sum > r.sum
                } else {
                    l.count > r.count
                }
            }
            ValueType::FloatHistogram => {
                let Some((_, l)) = left.at_float_histogram() else {
                    return true;
                };
                let Some((_, r)) = right.at_float_histogram() else {
                    return false;
                };
                if l.count == r.count {
                    l.sum > r.sum
                } else {
                    l.count > r.count
                }
            }
            _ => true,
        };
    }
    if left_type == ValueType::FloatHistogram || right_type == ValueType::FloatHistogram {
        return left_type == ValueType::FloatHistogram;
    }
    if left_type == ValueType::Histogram || right_type == ValueType::Histogram {
        return left_type == ValueType::Histogram;
    }
    true
}

pub fn batch_at_time(batch: &Batch) -> i64 {
    batch.at_time()
}
pub fn batch_has_next(batch: &Batch) -> ValueType {
    batch.has_next()
}
pub fn batch_next(batch: &mut Batch) {
    batch.next();
}

#[allow(dead_code)]
fn _ordering_is_used(_: Ordering) {}
#[allow(dead_code)]
fn _sample_pair_is_used(_: SamplePair) {}
#[allow(dead_code)]
fn _batch_size_is_used() -> usize {
    BATCH_SIZE
}
#[allow(dead_code)]
fn _chunk_iterator_is_used(_: Option<Box<dyn ChunkIterator>>) {}
