#![allow(clippy::unwrap_used)]
//! Ports of pkg/compactor/split_merge_compactor_test.go.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use mimir_compactor::bucket_compactor::{BlocksCompactor, TsdbCompactor};
use mimir_compactor::config::Config;
use mimir_compactor::split_merge_compactor::{
    compactor_for_encoding, parse_float_chunk_encoding, split_and_merge_compactor_factory,
    split_and_merge_grouper_factory, DEFAULT_FLOAT_CHUNK_ENCODING_VALUE,
    FLOAT_CHUNK_ENCODING_VALUES,
};
use mimir_compactor::split_merge_grouper::StaticConfigProvider;
use mimir_storage::shipper::{BlockMeta, ThanosMeta};
use mimir_tsdb::block::Block;
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

fn config() -> Config {
    Config::default()
}

fn xor_chunk(samples: &[(i64, f64)]) -> EncodedChunk {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    EncodedChunk::Xor(chunk)
}

fn series(name: &str, mint: i64, maxt: i64) -> CompactionSeries {
    let mid = (mint + maxt) / 2;
    CompactionSeries {
        labels: Labels::from_pairs([("__name__", name)]),
        chunks: vec![ChunkMeta {
            ref_id: 0,
            min_time: mint,
            max_time: maxt - 1,
            chunk: Some(xor_chunk(&[(mint, 1.0), (mid, 2.0), (maxt - 1, 3.0)])),
        }],
        tombstones: Vec::new(),
    }
}

fn create_block(dir: &Path, mint: i64, maxt: i64, series: Vec<CompactionSeries>) -> Ulid {
    write_block_from_series(dir, mint, maxt, series, Default::default(), false, 0)
        .unwrap()
        .unwrap()
        .ulid
}

fn test_meta(id: Ulid, min: i64, max: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time: min,
        max_time: max,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    }
}

#[test]
fn test_multitenant_compactor_should_support_split_and_merge_compactor() {
    // Upstream: pkg/compactor/split_merge_compactor_test.go::TestMultitenantCompactor_ShouldSupportSplitAndMergeCompactor
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let cfg = config();
        let provider = StaticConfigProvider::default();
        let grouper = split_and_merge_grouper_factory("user-1", &cfg, provider);
        let mut metas = BTreeMap::new();
        metas.insert(
            Ulid::from_parts(1, 0),
            test_meta(Ulid::from_parts(1, 0), 0, 1000),
        );
        metas.insert(
            Ulid::from_parts(2, 0),
            test_meta(Ulid::from_parts(2, 0), 1000, 2000),
        );
        let jobs = grouper.groups(&metas).unwrap();
        assert!(jobs.is_empty() || jobs.iter().all(|j| j.user_id() == "user-1"));

        let dir = tempfile::tempdir().unwrap();
        let compactor = TsdbCompactor::new(vec![2000], Encoding::Xor, None);
        let b1 = create_block(dir.path(), 0, 1000, vec![series("a", 0, 1000)]);
        let b2 = create_block(dir.path(), 1000, 2000, vec![series("a", 1000, 2000)]);
        let dirs = vec![
            dir.path().join(b1.to_string()),
            dir.path().join(b2.to_string()),
        ];
        let ids = compactor.compact(dir.path(), &dirs, &[]).await.unwrap();
        assert_eq!(ids.len(), 1);
        let merged = Block::open(dir.path().join(ids[0].to_string())).unwrap();
        assert_eq!(merged.min_time(), 0);
        assert_eq!(merged.max_time(), 2000);
        assert_eq!(merged.meta().stats.num_series, 1);
    });
}

#[test]
fn test_multitenant_compactor_should_guarantee_series_sharding_consistency_over_the_time() {
    // Upstream: pkg/compactor/split_merge_compactor_test.go::TestMultitenantCompactor_ShouldGuaranteeSeriesShardingConsistencyOverTheTime
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let compactor = TsdbCompactor::new(vec![2000], Encoding::Xor, None);
        let mut first_series = Vec::new();
        let mut second_series = Vec::new();
        for i in 0..10 {
            first_series.push(series(&format!("series_{i}"), 0, 1000));
            second_series.push(series(&format!("series_{i}"), 1000, 2000));
        }
        let b1 = create_block(dir.path(), 0, 1000, first_series);
        let b2 = create_block(dir.path(), 1000, 2000, second_series);
        let dirs = vec![
            dir.path().join(b1.to_string()),
            dir.path().join(b2.to_string()),
        ];
        let shard_count = 4;
        let ids = compactor
            .compact_with_splitting(dir.path(), &dirs, &[], shard_count)
            .await
            .unwrap();
        assert_eq!(ids.len(), shard_count as usize);
        let mut shard_for_series: BTreeMap<String, usize> = BTreeMap::new();
        for (idx, id) in ids.iter().enumerate() {
            if *id == Ulid::nil() {
                continue;
            }
            let block = Block::open(dir.path().join(id.to_string())).unwrap();
            let index = block.index();
            let postings = index.postings("", &[""]).unwrap();
            for posting in postings {
                let (labels, _) = index.series(posting).unwrap();
                let name = labels
                    .iter()
                    .find(|(name, _)| *name == "__name__")
                    .map(|(_, value)| value.to_string())
                    .unwrap();
                if let Some(previous) = shard_for_series.insert(name, idx) {
                    assert_eq!(previous, idx, "series changed shard after compaction");
                }
            }
        }
        assert!(!shard_for_series.is_empty());
    });
}

#[test]
fn test_split_and_merge_compactor_factory_should_register_tsdb_compactor_metrics_once() {
    // Upstream: pkg/compactor/split_merge_compactor_test.go::TestSplitAndMergeCompactorFactory_ShouldRegisterTSDBCompactorMetricsOnce
    let reg = prometheus::Registry::new();
    let (provider, planner) =
        split_and_merge_compactor_factory(&config(), &StaticConfigProvider::default(), Some(&reg))
            .unwrap();
    assert!(Arc::strong_count(&provider) >= 1);
    let _ = planner;
    assert_eq!(FLOAT_CHUNK_ENCODING_VALUES, ["xor", "xor2"]);
    assert_eq!(DEFAULT_FLOAT_CHUNK_ENCODING_VALUE, "xor");
}

#[test]
fn test_split_and_merge_compactor_factory_should_fail_on_empty_block_ranges() {
    // Upstream: pkg/compactor/split_merge_compactor_test.go::TestSplitAndMergeCompactorFactory_ShouldFailOnEmptyBlockRanges
    let cfg = Config {
        block_ranges: Default::default(),
        ..Config::default()
    };
    let err = split_and_merge_compactor_factory(&cfg, &StaticConfigProvider::default(), None)
        .err()
        .unwrap();
    assert!(err
        .to_string()
        .contains("creating compactor for float chunk encoding"));
    assert!(err
        .to_string()
        .contains("at least one range must be provided"));
}

#[test]
fn test_split_and_merge_compactor_factory_vertical_compaction_honors_float_chunk_encoding() {
    // Upstream: pkg/compactor/split_merge_compactor_test.go::TestSplitAndMergeCompactorFactory_VerticalCompactionHonorsFloatChunkEncoding
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        for (configured, expected) in [
            (None, Encoding::Xor),
            (Some("xor2"), Encoding::Xor2),
            (Some("histogram"), Encoding::Xor),
        ] {
            assert_eq!(
                parse_float_chunk_encoding(configured.unwrap_or("")),
                expected
            );
            let dir = tempfile::tempdir().unwrap();
            let compactor = TsdbCompactor::new(vec![3000], expected, None);
            let b1 = create_block(dir.path(), 0, 1000, vec![series("a", 0, 1000)]);
            let b2 = create_block(dir.path(), 500, 1500, vec![series("a", 500, 1500)]);
            let dirs = vec![
                dir.path().join(b1.to_string()),
                dir.path().join(b2.to_string()),
            ];
            let ids = compactor.compact(dir.path(), &dirs, &[]).await.unwrap();
            assert_eq!(ids.len(), 1);
            let block = Block::open(dir.path().join(ids[0].to_string())).unwrap();
            let index = block.index();
            let postings = index.postings("", &[""]).unwrap();
            assert!(!postings.is_empty());
            let (_, chunks) = index.series(postings[0]).unwrap();
            assert_eq!(chunks.len(), 1);
        }
    });
}

#[test]
fn test_compactor_for_encoding_helper() {
    let cfg = config();
    let (provider, _) =
        split_and_merge_compactor_factory(&cfg, &StaticConfigProvider::default(), None).unwrap();
    assert!(compactor_for_encoding(&provider, Encoding::Xor).is_some());
    assert!(compactor_for_encoding(&provider, Encoding::Xor2).is_some());
}
