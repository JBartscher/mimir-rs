#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/block.go.

use mimir_proto::storepb::{AggrChunk, Chunk};
use mimir_querier::block::new_block_querier_series_iterator;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};
use mimir_storage::series::{Labels, SeriesIterator};
use mimir_tsdb::chunkenc::ValueType;

fn aggr_chunk(samples: &mut [(i64, f64)]) -> AggrChunk {
    samples.sort_by_key(|sample| sample.0);
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    for &(timestamp, value) in samples.iter() {
        data.add(SamplePair { timestamp, value }).unwrap();
    }
    AggrChunk {
        min_time: samples.first().unwrap().0,
        max_time: samples.last().unwrap().0,
        raw: Chunk {
            r#type: mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
            data: data.marshal().unwrap().into(),
        },
    }
}

fn collect(iter: &mut dyn SeriesIterator) -> Vec<(i64, f64)> {
    let mut out = Vec::new();
    while iter.next() != ValueType::None {
        let sample = iter.at();
        assert_eq!(sample.0, iter.at_t());
        out.push(sample);
    }
    assert!(iter.err().is_none());
    out
}

// Upstream: pkg/querier/block_test.go::TestBlockQuerierSeriesIterator_ShouldMergeOverlappingChunks
#[test]
fn test_block_querier_series_iterator_should_merge_overlapping_chunks() {
    let chunk1 = aggr_chunk(&mut [(1, 1.0), (3, 3.0), (7, 7.0)]);
    let chunk2 = aggr_chunk(&mut [(2, 2.0), (5, 5.0), (9, 9.0)]);
    let chunk3 = aggr_chunk(&mut [(4, 4.0), (6, 6.0), (8, 8.0)]);
    let permutations = [
        [&chunk1, &chunk2, &chunk3],
        [&chunk1, &chunk3, &chunk2],
        [&chunk2, &chunk1, &chunk3],
        [&chunk2, &chunk3, &chunk1],
        [&chunk3, &chunk1, &chunk2],
        [&chunk3, &chunk2, &chunk1],
    ];
    let expected = vec![
        (1, 1.0),
        (2, 2.0),
        (3, 3.0),
        (4, 4.0),
        (5, 5.0),
        (6, 6.0),
        (7, 7.0),
        (8, 8.0),
        (9, 9.0),
    ];
    for permutation in permutations {
        let chunks = permutation.into_iter().cloned().collect();
        let mut iter = new_block_querier_series_iterator(None, Labels::empty(), chunks);
        assert_eq!(collect(iter.as_mut()), expected);
    }
}

// Upstream: pkg/querier/block_test.go::TestBlockQuerierSeriesIterator_ShouldMergeNonOverlappingChunks
#[test]
fn test_block_querier_series_iterator_should_merge_non_overlapping_chunks() {
    let chunk1 = aggr_chunk(&mut [(1, 1.0), (2, 2.0), (3, 3.0)]);
    let chunk2 = aggr_chunk(&mut [(4, 4.0), (5, 5.0), (6, 6.0)]);
    let mut iter = new_block_querier_series_iterator(None, Labels::empty(), vec![chunk1, chunk2]);
    assert_eq!(
        collect(iter.as_mut()),
        vec![(1, 1.0), (2, 2.0), (3, 3.0), (4, 4.0), (5, 5.0), (6, 6.0)]
    );
}

// Upstream: pkg/querier/block_test.go::TestBlockQuerierSeriesIterator_SeekWithNonOverlappingChunks
#[test]
fn test_block_querier_series_iterator_seek_with_non_overlapping_chunks() {
    let chunk1 = aggr_chunk(&mut [(1, 1.0), (2, 2.0), (3, 3.0)]);
    let chunk2 = aggr_chunk(&mut [(4, 4.0), (5, 5.0), (6, 6.0)]);
    let chunk3 = aggr_chunk(&mut [(7, 7.0), (8, 8.0), (9, 9.0)]);
    let mut iter =
        new_block_querier_series_iterator(None, Labels::empty(), vec![chunk1, chunk2, chunk3]);

    for (target, expected) in [(2, (2, 2.0)), (3, (3, 3.0)), (4, (4, 4.0)), (8, (8, 8.0))] {
        assert_eq!(iter.seek(target), ValueType::Float);
        assert_eq!(iter.at(), expected);
        assert_eq!(iter.at_t(), expected.0);
    }

    let mut actual = vec![iter.at()];
    while iter.next() != ValueType::None {
        let sample = iter.at();
        assert_eq!(sample.0, iter.at_t());
        actual.push(sample);
    }
    assert!(iter.err().is_none());
    assert_eq!(actual, vec![(8, 8.0), (9, 9.0)]);
}

// Upstream: pkg/querier/block_test.go::TestBlockQuerierSeriesIterator_SeekPastEnd
#[test]
fn test_block_querier_series_iterator_seek_past_end() {
    let chunk1 = aggr_chunk(&mut [(1, 1.0), (2, 2.0), (3, 3.0)]);
    let chunk2 = aggr_chunk(&mut [(4, 4.0), (5, 5.0), (6, 6.0)]);
    let chunk3 = aggr_chunk(&mut [(7, 7.0), (8, 8.0), (9, 9.0)]);
    let mut iter =
        new_block_querier_series_iterator(None, Labels::empty(), vec![chunk1, chunk2, chunk3]);
    assert_eq!(iter.seek(10), ValueType::None);
}
