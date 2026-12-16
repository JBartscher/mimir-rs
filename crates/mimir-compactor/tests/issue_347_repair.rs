//! Go `repairIssue347` / `block.Repair` with `IgnoreIssue347OutsideChunk`
//! (pkg/compactor/bucket_compactor.go, pkg/storage/tsdb/block/index.go).

use std::path::Path;

use mimir_compactor::bucket_compactor::{download_block, repair_issue_347};
use mimir_storage::shipper::{BlockMeta, SourceType};
use mimir_storage::BucketClient;
use mimir_tsdb::block::{Block, BlockMetaCompaction};
use mimir_tsdb::chunkenc::{EncodedChunk, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
use mimir_tsdb::labels::Labels;
use prometheus::Counter;
use ulid::Ulid;

fn series(name: &str, samples: &[(i64, f64)]) -> CompactionSeries {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    CompactionSeries {
        labels: Labels::from_pairs([("__name__", name)]),
        chunks: vec![ChunkMeta {
            ref_id: 0,
            min_time: samples.first().unwrap().0,
            max_time: samples.last().unwrap().0,
            chunk: Some(EncodedChunk::Xor(chunk)),
        }],
        tombstones: Vec::new(),
    }
}

/// Writes a block over [0, 2000), uploads it with the meta max time lowered to `meta_max`.
async fn upload_block_with_meta_max(
    bucket: &BucketClient,
    series: Vec<CompactionSeries>,
    meta_max: i64,
) -> Ulid {
    let stage = tempfile::tempdir().unwrap();
    let written = write_block_from_series(
        stage.path(),
        0,
        2000,
        series,
        BlockMetaCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let dir = stage.path().join(written.ulid.to_string());
    let mut meta = BlockMeta::read_from_dir(&dir).unwrap();
    meta.compaction.sources = vec![written.ulid];
    meta.thanos.source = SourceType::Receive;
    meta.thanos.labels.insert("zone".into(), "a".into());
    meta.max_time = meta_max;
    mimir_storage::shipper::upload_block(bucket, &dir, Some(meta))
        .await
        .unwrap();
    written.ulid
}

async fn block_ids(bucket: &BucketClient) -> Vec<Ulid> {
    let mut ids = Vec::new();
    for name in bucket.iter_dir("").await.unwrap() {
        if let Ok(id) = Ulid::from_string(name.trim_end_matches('/')) {
            if bucket.exists(&format!("{id}/meta.json")).await.unwrap() {
                ids.push(id);
            }
        }
    }
    ids
}

fn series_names(dir: &Path) -> Vec<String> {
    let block = Block::open(dir).unwrap();
    let index = block.index();
    let mut names: Vec<String> = index
        .postings("", &[""])
        .unwrap()
        .into_iter()
        .map(|r| index.series(r).unwrap().0.get("__name__").to_string())
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn repair_drops_chunks_starting_at_block_max_time_and_replaces_the_block() {
    let bucket = BucketClient::new_in_memory("test");
    // "bad" holds a chunk [1000, 1030] that starts exactly at the block max time: Prometheus issue 347.
    let id = upload_block_with_meta_max(
        &bucket,
        vec![
            series("good", &[(10, 1.0), (500, 2.0), (999, 3.0)]),
            series("bad", &[(1000, 1.0), (1030, 2.0)]),
        ],
        1000,
    )
    .await;

    let marked = Counter::new("marked", "marked").unwrap();
    repair_issue_347(&bucket, &marked, id).await.unwrap();

    assert_eq!(marked.get() as u64, 1);
    assert!(
        bucket
            .exists(&format!("{id}/deletion-mark.json"))
            .await
            .unwrap(),
        "the broken block must be marked for deletion"
    );
    assert!(
        bucket
            .exists(&format!("markers/{id}-deletion-mark.json"))
            .await
            .unwrap(),
        "and carry a global marker"
    );

    let ids = block_ids(&bucket).await;
    assert_eq!(ids.len(), 2, "broken and repaired block: {ids:?}");
    let repaired = ids.into_iter().find(|i| *i != id).unwrap();
    let dest = tempfile::tempdir().unwrap();
    download_block(&bucket, repaired, &dest.path().join("b"))
        .await
        .unwrap();
    assert_eq!(
        series_names(&dest.path().join("b")),
        vec!["good".to_string()]
    );

    let meta = BlockMeta::read_from_dir(dest.path().join("b")).unwrap();
    assert_eq!(meta.thanos.source, SourceType::CompactorRepair);
    assert_eq!(
        meta.thanos.labels.get("zone").map(String::as_str),
        Some("a"),
        "external labels are kept"
    );
    assert_eq!((meta.min_time, meta.max_time), (0, 1000));
    assert_eq!(meta.compaction.level, 1);
    assert_eq!(
        meta.compaction.sources,
        vec![id],
        "Go copies the compaction metadata of the broken block"
    );
    assert_eq!(meta.stats.num_series, 1);
    assert_eq!(meta.stats.num_samples, 3);
}

#[tokio::test]
async fn repair_of_a_block_without_valid_series_only_retires_it() {
    let bucket = BucketClient::new_in_memory("test");
    let id = upload_block_with_meta_max(
        &bucket,
        vec![series("bad", &[(1000, 1.0), (1030, 2.0)])],
        1000,
    )
    .await;
    let marked = Counter::new("marked", "marked").unwrap();
    repair_issue_347(&bucket, &marked, id).await.unwrap();
    assert!(bucket
        .exists(&format!("{id}/deletion-mark.json"))
        .await
        .unwrap());
    assert_eq!(block_ids(&bucket).await, vec![id]);
}

#[tokio::test]
async fn repair_of_a_missing_block_fails_without_marking_anything() {
    let bucket = BucketClient::new_in_memory("test");
    let marked = Counter::new("marked", "marked").unwrap();
    let err = repair_issue_347(&bucket, &marked, Ulid::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("download block"), "{err}");
    assert_eq!(marked.get() as u64, 0);
}
