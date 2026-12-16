#![allow(clippy::unwrap_used)]
//! Ports of Mimir pkg/storage/tsdb/block/index_test.go.

use mimir_storage::shipper::{
    BlockMeta, BlockMetaCompaction, BlockStats, ThanosMeta, TSDB_VERSION_1,
};
use mimir_storage::tsdb_blocks::block::index::{
    gather_block_health_stats, read_block_series, rewrite, update_stats, verify_block, write_block,
    write_block_with_chunk_segment_size, ChunkData, ChunkEncoding, ChunkMeta, HealthStats,
    SeriesEntry,
};
use ulid::Ulid;

fn real_chunk(encoding: ChunkEncoding, samples: u64, min: i64, max: i64) -> ChunkMeta {
    ChunkMeta {
        ref_id: 0,
        min_time: min,
        max_time: max,
        chunk: ChunkData::for_test_with_range(encoding, samples, min, max),
    }
}

fn chunk(encoding: ChunkEncoding, samples: u64, min: i64, max: i64) -> ChunkMeta {
    ChunkMeta {
        ref_id: 0,
        min_time: min,
        max_time: max,
        chunk: ChunkData::for_test(encoding, samples),
    }
}

// Upstream: pkg/storage/tsdb/block/index_test.go::TestHealthStats_AnyErr
#[test]
fn test_health_stats_any_err() {
    let cases = [
        (
            "critical error",
            HealthStats {
                index_format: 2,
                outside_chunks: 1,
                complete_outside_chunks: 1,
                ..Default::default()
            },
            false,
        ),
        (
            "invalid index version",
            HealthStats {
                index_format: 1,
                ..Default::default()
            },
            false,
        ),
        (
            "issue 347 outside chunks",
            HealthStats {
                index_format: 2,
                outside_chunks: 1,
                issue_347_outside_chunks: 1,
                ..Default::default()
            },
            false,
        ),
        (
            "out of order labels",
            HealthStats {
                index_format: 2,
                out_of_order_labels: 1,
                ..Default::default()
            },
            false,
        ),
        (
            "out of order chunks",
            HealthStats {
                index_format: 2,
                total_series: 100,
                out_of_order_series: 50,
                out_of_order_chunks: 10,
                ..Default::default()
            },
            false,
        ),
        (
            "success",
            HealthStats {
                index_format: 2,
                ..Default::default()
            },
            true,
        ),
    ];
    for (name, stats, success) in cases {
        assert_eq!(success, stats.any_err().is_none(), "{name}");
    }
}

// Upstream: pkg/storage/tsdb/block/index_test.go::TestUpdateStatsCountsSamplesByEncoding
#[test]
fn test_update_stats_counts_samples_by_encoding() {
    let chunks = vec![
        chunk(ChunkEncoding::Xor, 2, 0, 0),
        chunk(ChunkEncoding::Xor2, 1, 0, 0),
        chunk(ChunkEncoding::Histogram, 1, 0, 0),
        chunk(ChunkEncoding::FloatHistogram, 1, 0, 0),
        chunk(ChunkEncoding::HistogramSt, 1, 0, 0),
        chunk(ChunkEncoding::FloatHistogramSt, 1, 0, 0),
    ];
    let mut stats = BlockStats::default();
    update_stats(&mut stats, 1, &chunks);
    assert_eq!(6, stats.num_chunks);
    assert_eq!(7, stats.num_samples);
    assert_eq!(3, stats.num_float_samples);
    assert_eq!(4, stats.num_histogram_samples);
}

#[test]
fn verify_go_block_and_query_rewritten_postings() {
    // Generated with go-oracle write-tsdb-fixture: job="api", (1000, 1), (2000, 2).
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/go-block");
    let mut meta = BlockMeta::read_from_dir(&dir).unwrap();
    verify_block(&dir, meta.min_time, meta.max_time, true).unwrap();
    let out = tempfile::tempdir().unwrap();
    rewrite(&dir, out.path(), &mut meta, |_| false).unwrap();
    assert_eq!(meta.stats.num_samples, 2);
    assert_eq!(meta.stats.num_series, 1);
    let bytes = std::fs::read(out.path().join("index")).unwrap();
    assert_eq!(bytes.as_slice(), include_bytes!("fixtures/go-block/index"));
    let reader = mimir_tsdb::index::IndexReader::from_bytes(bytes).unwrap();
    let all = reader.postings("", &[""]).unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(reader.postings("job", &["api"]).unwrap(), all);
    let (labels, chunks) = reader.series(all[0]).unwrap();
    assert_eq!(labels.iter().collect::<Vec<_>>(), [("job", "api")]);
    assert_eq!((chunks[0].min_time, chunks[0].max_time), (1000, 2000));
}

#[test]
fn split_stats_decode_gauge_histogram_counts() {
    use mimir_tsdb::chunkenc::{
        CounterResetHint, FloatHistogramStChunk, Histogram, HistogramStChunk,
    };

    let h = Histogram {
        counter_reset_hint: CounterResetHint::GaugeType,
        count: 1,
        zero_count: 1,
        ..Default::default()
    };
    let mut int_chunk = HistogramStChunk::new();
    int_chunk
        .appender()
        .unwrap()
        .append_histogram(None, 1000, 2000, &h, false)
        .unwrap();
    let mut float_chunk = FloatHistogramStChunk::new();
    float_chunk
        .appender()
        .unwrap()
        .append_float_histogram(None, 1000, 2000, &h.to_float(), false)
        .unwrap();
    let chunks = [
        (ChunkEncoding::HistogramSt, int_chunk.into_bytes()),
        (ChunkEncoding::FloatHistogramSt, float_chunk.into_bytes()),
    ]
    .map(|(encoding, data)| ChunkMeta {
        ref_id: 0,
        min_time: 2000,
        max_time: 2000,
        chunk: ChunkData::from_encoded(encoding, data).unwrap(),
    });
    let mut stats = BlockStats::default();
    update_stats(&mut stats, 1, &chunks);
    assert_eq!(stats.num_samples, 2);
    assert_eq!(stats.num_histogram_samples, 2);
}

fn create_test_block(dir: &std::path::Path, id: Ulid) -> BlockMeta {
    let meta = BlockMeta {
        ulid: id,
        min_time: 0,
        max_time: 1000,
        stats: BlockStats::default(),
        compaction: BlockMetaCompaction {
            level: 1,
            sources: vec![id],
            ..Default::default()
        },
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            ..Default::default()
        },
    };
    let mut series = vec![
        SeriesEntry {
            labels: vec![("a".into(), "1".into())],
            chunks: vec![
                real_chunk(ChunkEncoding::Xor, 117, 0, 696),
                real_chunk(ChunkEncoding::Xor, 33, 702, 894),
            ],
        },
        SeriesEntry {
            labels: vec![("a".into(), "2".into())],
            chunks: vec![
                real_chunk(ChunkEncoding::Histogram, 107, 0, 636),
                real_chunk(ChunkEncoding::Histogram, 43, 642, 894),
            ],
        },
        SeriesEntry {
            labels: vec![("a".into(), "3".into())],
            chunks: vec![
                real_chunk(ChunkEncoding::FloatHistogram, 27, 0, 156),
                real_chunk(ChunkEncoding::FloatHistogram, 28, 162, 324),
                real_chunk(ChunkEncoding::FloatHistogram, 31, 330, 510),
                real_chunk(ChunkEncoding::FloatHistogram, 33, 516, 708),
                real_chunk(ChunkEncoding::FloatHistogram, 31, 714, 894),
            ],
        },
        SeriesEntry {
            labels: vec![("a".into(), "4".into())],
            chunks: vec![
                real_chunk(ChunkEncoding::Xor, 117, 0, 696),
                real_chunk(ChunkEncoding::Xor, 33, 702, 894),
            ],
        },
        SeriesEntry {
            labels: vec![("a".into(), "1".into()), ("b".into(), "1".into())],
            chunks: vec![
                real_chunk(ChunkEncoding::Histogram, 107, 0, 636),
                real_chunk(ChunkEncoding::Histogram, 43, 642, 894),
            ],
        },
    ];
    write_block(dir, &meta, &mut series).expect("write block");
    meta
}

// Upstream: pkg/storage/tsdb/block/index_test.go::TestRewrite
#[test]
fn test_rewrite() {
    const EXCLUDE_TIME: i64 = 600;
    let tmp = tempfile::tempdir().expect("tempdir");
    let block_id = Ulid::from_parts(1, 0);
    let block_dir = tmp.path().join(block_id.to_string());
    let mut meta = create_test_block(&block_dir, block_id);

    let mut total_chunks = 0usize;
    let mut ignored_chunks = 0usize;
    let source = read_block_series(&block_dir).expect("read source");
    for entry in &source {
        for c in &entry.chunks {
            total_chunks += 1;
            if c.min_time <= EXCLUDE_TIME && EXCLUDE_TIME <= c.max_time {
                ignored_chunks += 1;
            }
        }
    }
    assert!(ignored_chunks > 0);
    assert!(total_chunks > ignored_chunks);

    let out_id = Ulid::from_parts(1, 0);
    let out_dir = tmp.path().join(out_id.to_string());
    let mut out_meta = BlockMeta {
        ulid: out_id,
        ..meta.clone()
    };
    rewrite(&block_dir, &out_dir, &mut out_meta, |c| {
        c.min_time <= EXCLUDE_TIME && EXCLUDE_TIME <= c.max_time
    })
    .expect("rewrite");

    assert_eq!(5, out_meta.stats.num_series);
    assert_eq!(269, out_meta.stats.num_samples);
    assert_eq!(66, out_meta.stats.num_float_samples);
    assert_eq!(203, out_meta.stats.num_histogram_samples);

    let rewritten = read_block_series(&out_dir).expect("read rewritten");
    let mut result_chunks = 0usize;
    for entry in &rewritten {
        for c in &entry.chunks {
            assert!(c.min_time > EXCLUDE_TIME || c.max_time < EXCLUDE_TIME);
            result_chunks += 1;
        }
    }
    assert_eq!(total_chunks - ignored_chunks, result_chunks);

    let health = gather_block_health_stats(&out_dir, 0, 1000, true).expect("health");
    assert!(health.any_err().is_none(), "{:?}", health.any_err());
    verify_block(&out_dir, 0, 1000, true).expect("verify");

    meta.stats = out_meta.stats.clone();
    assert_eq!(meta.stats.num_samples, 269);
}

fn test_meta(id: Ulid) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time: 0,
        max_time: 1000,
        stats: BlockStats::default(),
        compaction: BlockMetaCompaction {
            level: 1,
            sources: vec![id],
            ..Default::default()
        },
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            ..Default::default()
        },
    }
}

fn chunk_segment_files(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join("chunks"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

// Regression: write_block/rewrite used to put every chunk into chunks/000001 and use the
// absolute byte offset as ChunkRef, so offsets >= 2^32 overflowed into the segment index.
// Upstream (index.go rewrite) goes through chunks.Writer, which rotates segments and returns
// (segment << 32 | offset) refs.
#[test]
fn write_block_rotates_chunk_segments_and_encodes_refs() {
    use mimir_tsdb::chunks_block::{BlockChunkRef, BlockChunksReader, SEGMENT_HEADER_SIZE};

    const SEGMENT_SIZE: usize = 256;
    let tmp = tempfile::tempdir().unwrap();
    let id = Ulid::from_parts(2, 0);
    let dir = tmp.path().join(id.to_string());
    let meta = test_meta(id);
    let mut series: Vec<SeriesEntry> = (0..6)
        .map(|i| SeriesEntry {
            labels: vec![("a".into(), i.to_string())],
            chunks: vec![
                real_chunk(ChunkEncoding::Xor, 40, 0, 390),
                real_chunk(ChunkEncoding::Xor, 40, 400, 790),
            ],
        })
        .collect();
    write_block_with_chunk_segment_size(&dir, &meta, &mut series, SEGMENT_SIZE).unwrap();

    let segments = chunk_segment_files(&dir);
    assert!(
        segments.len() > 1,
        "expected segment rotation, got {segments:?}"
    );
    for (i, name) in segments.iter().enumerate() {
        assert_eq!(name, &format!("{:06}", i + 1));
    }

    let reader = BlockChunksReader::open(dir.join("chunks")).unwrap();
    let mut seen_segments = std::collections::BTreeSet::new();
    for entry in &series {
        for c in &entry.chunks {
            let (seg, off) = BlockChunkRef(c.ref_id).unpack();
            assert!((seg as usize) < segments.len());
            assert!(off as usize >= SEGMENT_HEADER_SIZE);
            assert!((off as usize) < SEGMENT_SIZE);
            seen_segments.insert(seg);
            assert_eq!(
                reader.chunk(c.ref_id).unwrap().as_bytes(),
                c.chunk.data.as_slice()
            );
        }
    }
    assert_eq!(seen_segments.len(), segments.len());

    let read_back = read_block_series(&dir).unwrap();
    assert_eq!(read_back, series);
    verify_block(&dir, 0, 1000, true).unwrap();

    let out_id = Ulid::from_parts(3, 0);
    let out_dir = tmp.path().join(out_id.to_string());
    let mut out_meta = BlockMeta {
        ulid: out_id,
        ..meta.clone()
    };
    rewrite(&dir, &out_dir, &mut out_meta, |_| false).unwrap();
    assert_eq!(out_meta.stats.num_chunks, 12);
    let rewritten = read_block_series(&out_dir).unwrap();
    assert_eq!(rewritten.len(), series.len());
    for (a, b) in rewritten.iter().zip(&series) {
        assert_eq!(a.labels, b.labels);
        let ac: Vec<_> = a
            .chunks
            .iter()
            .map(|c| (c.min_time, c.max_time, &c.chunk))
            .collect();
        let bc: Vec<_> = b
            .chunks
            .iter()
            .map(|c| (c.min_time, c.max_time, &c.chunk))
            .collect();
        assert_eq!(ac, bc);
    }
    verify_block(&out_dir, 0, 1000, true).unwrap();
}

// Regression: deep verification only checked CRC and sample count, accepting chunks whose
// decoded samples disagree with the indexed [MinTime, MaxTime] (upstream verifyChunks).
#[test]
fn verify_block_rejects_chunk_samples_outside_indexed_bounds() {
    let cases = [
        (
            "max time past last sample",
            ChunkMeta {
                ref_id: 0,
                min_time: 0,
                max_time: 700,
                chunk: ChunkData::for_test_with_range(ChunkEncoding::Xor, 117, 0, 696),
            },
            "last sample doesn't match chunk MaxTime",
        ),
        (
            "min time before first sample",
            ChunkMeta {
                ref_id: 0,
                min_time: 10,
                max_time: 696,
                chunk: ChunkData::for_test_with_range(ChunkEncoding::Xor, 117, 0, 696),
            },
            "first sample doesn't match chunk MinTime",
        ),
        (
            "histogram max time before last sample",
            ChunkMeta {
                ref_id: 0,
                min_time: 0,
                max_time: 600,
                chunk: ChunkData::for_test_with_range(ChunkEncoding::Histogram, 107, 0, 636),
            },
            "last sample doesn't match chunk MaxTime",
        ),
    ];
    for (i, (name, chunk, want)) in cases.into_iter().enumerate() {
        let tmp = tempfile::tempdir().unwrap();
        let id = Ulid::from_parts(10 + i as u64, 0);
        let dir = tmp.path().join(id.to_string());
        let mut series = vec![SeriesEntry {
            labels: vec![("a".into(), "1".into())],
            chunks: vec![chunk],
        }];
        write_block(&dir, &test_meta(id), &mut series).unwrap();

        verify_block(&dir, 0, 1000, false).unwrap_or_else(|e| panic!("{name}: {e}"));
        let err = verify_block(&dir, 0, 1000, true)
            .expect_err(name)
            .to_string();
        assert!(err.contains(want), "{name}: {err}");
        assert!(err.contains("verify chunk 0 of series"), "{name}: {err}");
    }
}
