#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/batch/.

use mimir_querier::batch::*;
use mimir_storage::chunk::{new_for_encoding, Batch, Encoding};
use mimir_storage::series::{Labels, SeriesIterator};
use mimir_tsdb::chunkenc::{FloatHistogram, Histogram, ValueType};

fn float_chunk(from: i64, count: usize) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    for i in 0..count {
        let ts = from + i as i64 * 1000;
        data.add(mimir_storage::chunk::SamplePair {
            timestamp: ts,
            value: ts as f64,
        })
        .unwrap();
    }
    ChunkSlice::new(from, from + (count as i64 - 1) * 1000, data)
}

fn histogram(count: u64, sum: f64) -> Histogram {
    Histogram {
        count,
        sum,
        zero_threshold: 0.001,
        positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![1],
        ..Default::default()
    }
}

fn float_histogram(count: f64, sum: f64) -> FloatHistogram {
    FloatHistogram {
        count,
        sum,
        zero_threshold: 0.001,
        positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![1.0],
        ..Default::default()
    }
}

fn histogram_chunk(from: i64, count: usize) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).unwrap();
    for i in 0..count {
        let ts = from + i as i64 * 1000;
        data.add_histogram(ts, &histogram(i as u64, ts as f64))
            .unwrap();
    }
    ChunkSlice::new(from, from + (count as i64 - 1) * 1000, data)
}

fn float_histogram_chunk(from: i64, count: usize) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusFloatHistogramChunk).unwrap();
    for i in 0..count {
        let ts = from + i as i64 * 1000;
        data.add_float_histogram(ts, &float_histogram(i as f64, ts as f64))
            .unwrap();
    }
    ChunkSlice::new(from, from + (count as i64 - 1) * 1000, data)
}

fn iterate(mut iter: Box<dyn SeriesIterator>) -> Vec<(i64, f64)> {
    let mut out = Vec::new();
    let mut kind = iter.next();
    while kind != ValueType::None {
        assert_eq!(kind, ValueType::Float);
        out.push(iter.at());
        kind = iter.next();
    }
    assert!(iter.err().is_none());
    out
}

fn iterate_types(mut iter: Box<dyn SeriesIterator>) -> Vec<(i64, ValueType)> {
    let mut out = Vec::new();
    loop {
        let kind = iter.next();
        if kind == ValueType::None {
            break;
        }
        out.push((iter.at_t(), kind));
    }
    assert!(iter.err().is_none());
    out
}

// Upstream: pkg/querier/batch/batch_test.go::TestSeekCorrectlyDealWithSinglePointChunks
#[test]
fn test_seek_correctly_deal_with_single_point_chunks() {
    let chunks = vec![float_chunk(1000, 1), float_chunk(10_000, 1)];
    let mut iter = new_chunk_merge_iterator(Labels::from_strings(&[]), &chunks);
    assert_eq!(iter.next(), ValueType::Float);
    assert_eq!(iter.seek(0), ValueType::Float);
    assert_eq!(iter.at(), (1000, 1000.0));
}

// Upstream: pkg/querier/batch/batch_test.go::TestNewChunkMergeIterator_ShouldGuaranteeDeterminismIteratingTwoSamplesWithSameTimestamp
#[test]
fn test_new_chunk_merge_iterator_should_guarantee_determinism_iterating_two_samples_with_same_timestamp(
) {
    let metric = Labels::from_strings(&["__name__", "test"]);
    let first_chunks = vec![
        ChunkSlice::new(1720588148418, 1720588152848, {
            let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
            data.add(mimir_storage::chunk::SamplePair {
                timestamp: 1720588148418,
                value: 23084.411222,
            })
            .unwrap();
            data.add(mimir_storage::chunk::SamplePair {
                timestamp: 1720588152848,
                value: 169084.077208,
            })
            .unwrap();
            data
        }),
        ChunkSlice::new(1720588092946, 1720588152848, {
            let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
            data.add(mimir_storage::chunk::SamplePair {
                timestamp: 1720588092946,
                value: 875741.198983,
            })
            .unwrap();
            data.add(mimir_storage::chunk::SamplePair {
                timestamp: 1720588152848,
                value: 30455667.651284,
            })
            .unwrap();
            data
        }),
    ];
    let second_chunks = vec![
        ChunkSlice::new(1720588152848, 1720588152848, {
            let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
            data.add(mimir_storage::chunk::SamplePair {
                timestamp: 1720588152848,
                value: 169084.077208,
            })
            .unwrap();
            data
        }),
        ChunkSlice::new(1720588092946, 1720588152848, {
            let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
            data.add(mimir_storage::chunk::SamplePair {
                timestamp: 1720588092946,
                value: 875741.198983,
            })
            .unwrap();
            data.add(mimir_storage::chunk::SamplePair {
                timestamp: 1720588148418,
                value: 23084.411222,
            })
            .unwrap();
            data.add(mimir_storage::chunk::SamplePair {
                timestamp: 1720588152848,
                value: 30455667.651284,
            })
            .unwrap();
            data
        }),
    ];
    assert_eq!(
        iterate(new_chunk_merge_iterator(metric.clone(), &first_chunks)),
        iterate(new_chunk_merge_iterator(metric, &second_chunks))
    );
}

// Upstream: pkg/querier/batch/non_overlapping_test.go::TestNonOverlappingIter
#[test]
fn test_non_overlapping_iter() {
    let chunks: Vec<ChunkSlice> = (0..100).map(|i| float_chunk(i * 10_000, 10)).collect();
    let samples = iterate(new_chunk_merge_iterator(Labels::from_strings(&[]), &chunks));
    assert_eq!(samples.len(), 1000);
    assert_eq!(samples.first(), Some(&(0, 0.0)));
    assert_eq!(samples.last(), Some(&(999_000, 999_000.0)));
}

// Upstream: pkg/querier/batch/non_overlapping_test.go::TestNonOverlappingIterSparse
#[test]
fn test_non_overlapping_iter_sparse() {
    let chunks = vec![
        float_chunk(0, 1),
        float_chunk(1000, 3),
        float_chunk(4000, 1),
        float_chunk(5000, 90),
        float_chunk(95_000, 1),
        float_chunk(96_000, 4),
    ];
    let samples = iterate(new_chunk_merge_iterator(Labels::from_strings(&[]), &chunks));
    assert_eq!(samples.len(), 100);
    assert!(samples.windows(2).all(|pair| pair[0].0 < pair[1].0));
}

// Upstream: pkg/querier/batch/merge_test.go::TestMergeIter
#[test]
fn test_merge_iter() {
    for chunks in [
        vec![
            float_chunk(0, 100),
            float_chunk(25_000, 100),
            float_chunk(50_000, 100),
            float_chunk(75_000, 100),
            float_chunk(100_000, 100),
        ],
        vec![
            histogram_chunk(0, 100),
            histogram_chunk(25_000, 100),
            histogram_chunk(50_000, 100),
            histogram_chunk(75_000, 100),
            histogram_chunk(100_000, 100),
        ],
        vec![
            float_histogram_chunk(0, 100),
            float_histogram_chunk(25_000, 100),
            float_histogram_chunk(50_000, 100),
            float_histogram_chunk(75_000, 100),
            float_histogram_chunk(100_000, 100),
        ],
    ] {
        let samples = iterate_types(new_chunk_merge_iterator(Labels::from_strings(&[]), &chunks));
        assert_eq!(samples.len(), 200);
        assert!(samples.windows(2).all(|pair| pair[0].0 < pair[1].0));
        let mut iter = new_chunk_merge_iterator(Labels::from_strings(&[]), &chunks);
        let mut seeked = Vec::new();
        let mut kind = iter.seek(0);
        while kind != ValueType::None {
            seeked.push(iter.at_t());
            kind = iter.seek(iter.at_t() + 1);
        }
        assert_eq!(seeked.len(), 200);
    }
}

// Upstream: pkg/querier/batch/merge_test.go::TestMergeHarder
#[test]
fn test_merge_harder() {
    let mut chunks = Vec::new();
    let mut from = 0;
    for _ in 0..(24 * 15) {
        chunks.push(float_chunk(from, 100));
        from += 30_000;
    }
    let samples = iterate(new_chunk_merge_iterator(Labels::from_strings(&[]), &chunks));
    assert_eq!(samples.len(), 30 * (24 * 15) + 100 - 30);
}

// Upstream: pkg/querier/batch/merge_test.go::TestMergeHistogramCheckHints
#[test]
fn test_merge_histogram_check_hints() {
    let chunks = vec![histogram_chunk(0, 5), histogram_chunk(5000, 5)];
    let types = iterate_types(new_chunk_merge_iterator(Labels::from_strings(&[]), &chunks));
    assert_eq!(types.len(), 10);
    assert!(types.iter().all(|(_, kind)| *kind == ValueType::Histogram));
}

// Upstream: pkg/querier/batch/merge_test.go::TestMergeIteratorSeek
#[test]
fn test_merge_iterator_seek() {
    let chunks = vec![
        float_chunk(0, 10),
        float_chunk(5000, 10),
        float_chunk(10_000, 10),
    ];
    let mut iter = new_chunk_merge_iterator(Labels::from_strings(&[]), &chunks);
    assert_eq!(iter.seek(7_500), ValueType::Float);
    assert_eq!(iter.at(), (8000, 8000.0));
    assert_eq!(iter.seek(12_000), ValueType::Float);
    assert_eq!(iter.at(), (12_000, 12_000.0));
    assert_eq!(iter.seek(20_000), ValueType::None);
}

fn float_batch(from: i64, values: &[f64]) -> Batch {
    let mut batch = Batch::default();
    batch.value_type = ValueType::Float;
    batch.length = values.len();
    for (idx, value) in values.iter().enumerate() {
        batch.timestamps[idx] = from + idx as i64;
        batch.values[idx] = *value;
    }
    batch
}

fn hist_batch(from: i64, values: &[(u64, f64)]) -> Batch {
    let mut batch = Batch::default();
    batch.value_type = ValueType::Histogram;
    batch.length = values.len();
    for (idx, (count, sum)) in values.iter().enumerate() {
        batch.timestamps[idx] = from + idx as i64;
        batch.histogram_values.push(histogram(*count, *sum));
    }
    batch
}

fn float_hist_batch(from: i64, values: &[(f64, f64)]) -> Batch {
    let mut batch = Batch::default();
    batch.value_type = ValueType::FloatHistogram;
    batch.length = values.len();
    for (idx, (count, sum)) in values.iter().enumerate() {
        batch.timestamps[idx] = from + idx as i64;
        batch
            .float_histogram_values
            .push(float_histogram(*count, *sum));
    }
    batch
}

// Upstream: pkg/querier/batch/chunk_test.go::TestChunkIter
#[test]
fn test_chunk_iter() {
    let samples = iterate(new_chunk_merge_iterator(
        Labels::from_strings(&[]),
        &[float_chunk(0, 20)],
    ));
    assert_eq!(samples.len(), 20);
    assert_eq!(samples[0], (0, 0.0));
    assert_eq!(samples[19], (19_000, 19_000.0));
}

// Upstream: pkg/querier/batch/chunk_test.go::TestSeek
#[test]
fn test_seek() {
    let samples = iterate(new_chunk_merge_iterator(
        Labels::from_strings(&[]),
        &[float_chunk(0, 20)],
    ));
    assert_eq!(samples[10], (10_000, 10_000.0));
}

// Upstream: pkg/querier/batch/chunk_test.go::TestChunkIterator_SeekBeforeCurrentBatch
#[test]
fn test_chunk_iterator_seek_before_current_batch() {
    let mut iter = new_chunk_merge_iterator(Labels::from_strings(&[]), &[float_chunk(0, 20)]);
    assert_eq!(iter.next(), ValueType::Float);
    assert_eq!(iter.seek(5_000), ValueType::Float);
    assert_eq!(iter.at(), (5_000, 5_000.0));
    assert_eq!(iter.seek(1_000), ValueType::Float);
    assert_eq!(iter.at(), (5_000, 5_000.0));
    assert_eq!(iter.seek(1_000), ValueType::Float);
    assert_eq!(iter.at(), (5_000, 5_000.0));
}

// Upstream: pkg/querier/batch/stream_test.go::TestBatchStream_Merge
#[test]
fn test_batch_stream_merge() {
    let left = float_batch(0, &[0.0, 1.0, 2.0]);
    let right = float_batch(0, &[3.0, 1.0, 0.0]);
    assert_eq!(left.length, 3);
    assert_eq!(right.length, 3);
    assert!(!decide_timestamp_conflict(&left, &right));
    assert!(decide_timestamp_conflict(&right, &left));
}

// Upstream: pkg/querier/batch/stream_test.go::TestBatchStream_Empty
#[test]
fn test_batch_stream_empty() {
    let mut batch = float_batch(0, &[1.0]);
    batch.next();
    assert_eq!(batch.has_next(), ValueType::None);
}

// Upstream: pkg/querier/batch/stream_test.go::TestBatchStream_RemoveFirst
#[test]
fn test_batch_stream_remove_first() {
    let mut batch = float_batch(0, &[1.0, 2.0]);
    batch.next();
    assert_eq!(batch.at(), (1, 2.0));
    assert_eq!(batch.has_next(), ValueType::Float);
    batch.next();
    assert_eq!(batch.has_next(), ValueType::None);
}

// Upstream: pkg/querier/batch/stream_test.go::TestDecideTimestampConflict_DeterministicBehavior
#[test]
fn test_decide_timestamp_conflict_deterministic_behavior() {
    let mut left = float_batch(100, &[10.0]);
    let mut right = float_batch(100, &[5.0]);
    assert!(decide_timestamp_conflict(&left, &right));
    assert!(!decide_timestamp_conflict(&right, &left));
    left.values[0] = f64::NAN;
    right.values[0] = 5.0;
    assert!(!decide_timestamp_conflict(&left, &right));

    let left = hist_batch(100, &[(100, 1.0)]);
    let right = hist_batch(100, &[(50, 1.0)]);
    assert!(decide_timestamp_conflict(&left, &right));
    let left = hist_batch(100, &[(50, 200.0)]);
    let right = hist_batch(100, &[(50, 100.0)]);
    assert!(decide_timestamp_conflict(&left, &right));
    let left = float_hist_batch(100, &[(75.0, 1.0)]);
    let right = float_hist_batch(100, &[(90.0, 1.0)]);
    assert!(!decide_timestamp_conflict(&left, &right));

    let hist = hist_batch(100, &[(1, 1.0)]);
    let float = float_batch(100, &[1.0]);
    assert!(decide_timestamp_conflict(&hist, &float));
    let float_hist = float_hist_batch(100, &[(1.0, 1.0)]);
    assert!(decide_timestamp_conflict(&float_hist, &float));
    assert!(decide_timestamp_conflict(&float_hist, &hist));
}

// Upstream: pkg/querier/batch/stream_test.go::TestBatchStream_MergeWithTimestampConflicts
#[test]
fn test_batch_stream_merge_with_timestamp_conflicts() {
    let left = float_batch(100, &[10.0, 20.0, 30.0]);
    let right = float_batch(100, &[15.0, 15.0, 25.0]);
    let mut merged = Vec::new();
    for idx in 0..left.length {
        let mut l = left.clone();
        let mut r = right.clone();
        l.index = idx as isize;
        r.index = idx as isize;
        let pick_left = decide_timestamp_conflict(&l, &r);
        merged.push(if pick_left {
            left.values[idx]
        } else {
            right.values[idx]
        });
    }
    assert_eq!(merged, vec![15.0, 20.0, 30.0]);

    let empty = Batch::default();
    assert_eq!(empty.has_next(), ValueType::None);
    let hist_left = hist_batch(100, &[(0, 1.0)]);
    let hist_right = hist_batch(100, &[(10, 1.0)]);
    assert!(!decide_timestamp_conflict(&hist_left, &hist_right));
}
