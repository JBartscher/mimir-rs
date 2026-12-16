#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/blocks_finder_bucket_index.go.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use mimir_querier::blocks_finder_bucket_index::{
    new_bucket_index_too_old_error, BucketIndexBlocksFinder, BucketIndexBlocksFinderConfig,
};
use mimir_storage::tsdb_blocks::bucketindex::{
    write_index, Block, BlockDeletionMark, BlockDeletionMarks, Blocks, Index, LoaderConfig,
    INDEX_COMPRESSED_FILENAME, INDEX_VERSION_1,
};
use mimir_storage::BucketClient;
use ulid::Ulid;

const USER_ID: &str = "user-1";

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn block(id: u64, min_time: i64, max_time: i64) -> Block {
    Block {
        id: Ulid::from_parts(id, 0),
        min_time,
        max_time,
        ..Block::default()
    }
}

fn sorted_ids(blocks: &Blocks) -> Vec<Ulid> {
    let mut ids = blocks.get_ulids();
    ids.sort();
    ids
}

fn expected_ids(blocks: &[&Block]) -> Vec<Ulid> {
    let mut ids: Vec<Ulid> = blocks.iter().map(|block| block.id).collect();
    ids.sort();
    ids
}

// Upstream: pkg/querier/blocks_finder_bucket_index_test.go::TestBucketIndexBlocksFinder_GetBlocks
#[tokio::test]
async fn test_bucket_index_blocks_finder_get_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(dir.path()).unwrap();
    let block1 = block(1, 10, 15);
    let block2 = block(2, 12, 20);
    let block3 = block(3, 20, 30);
    let block4 = block(4, 30, 40);
    let block5 = block(5, 30, 40);
    let mark3 = BlockDeletionMark {
        id: block3.id,
        deletion_time: now(),
    };
    let mark5 = BlockDeletionMark {
        id: block5.id,
        deletion_time: now() - 7200,
    };
    let idx = Index {
        version: INDEX_VERSION_1,
        blocks: Blocks(vec![
            block1.clone(),
            block2.clone(),
            block3.clone(),
            block4.clone(),
            block5.clone(),
        ]),
        block_deletion_marks: BlockDeletionMarks(vec![mark3, mark5]),
        updated_at: now(),
    };
    write_index(bucket.clone(), USER_ID, &idx).await.unwrap();
    let finder = prepare_finder(&bucket).await;

    let cases: Vec<(&str, i64, i64, Vec<&Block>)> = vec![
        (
            "no matching block because the range is too low",
            0,
            5,
            vec![],
        ),
        (
            "no matching block because the range is too high",
            50,
            60,
            vec![],
        ),
        (
            "matching all blocks",
            0,
            60,
            vec![&block4, &block3, &block2, &block1],
        ),
        (
            "query range starting at a block maxT",
            block3.max_time,
            60,
            vec![&block4],
        ),
        (
            "query range ending at a block minT",
            block3.min_time,
            block4.min_time,
            vec![&block4, &block3],
        ),
        (
            "query range within a single block",
            block3.min_time + 2,
            block3.max_time - 2,
            vec![&block3],
        ),
        (
            "query range within multiple blocks",
            13,
            16,
            vec![&block2, &block1],
        ),
        (
            "query range matching exactly a single block",
            block3.min_time,
            block3.max_time - 1,
            vec![&block3],
        ),
    ];
    for (name, min_t, max_t, expected) in cases {
        let (blocks, metadata) = finder.get_blocks(USER_ID, min_t, max_t).await.unwrap();
        assert_eq!(sorted_ids(&blocks), expected_ids(&expected), "{name}");
        assert_eq!(metadata, Some(idx.metadata()), "{name}");
    }
    finder.stop().await;
}

async fn prepare_finder(bucket: &BucketClient) -> BucketIndexBlocksFinder {
    let cfg = BucketIndexBlocksFinderConfig {
        index_loader: LoaderConfig {
            check_interval: Duration::from_secs(60),
            update_on_stale_interval: Duration::from_secs(60),
            update_on_error_interval: Duration::from_secs(60),
            idle_timeout: Duration::from_secs(60),
        },
        max_stale_period: Duration::from_secs(3600),
        ignore_deletion_marks_delay: Duration::from_secs(3600),
    };
    let finder = BucketIndexBlocksFinder::new(cfg, bucket.clone(), None, None).unwrap();
    finder.start();
    finder
}

// Upstream: pkg/querier/blocks_finder_bucket_index_test.go::TestBucketIndexBlocksFinder_GetBlocks_BucketIndexDoesNotExist
#[tokio::test]
async fn test_bucket_index_blocks_finder_get_blocks_bucket_index_does_not_exist() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(dir.path()).unwrap();
    let finder = prepare_finder(&bucket).await;
    let (blocks, metadata) = finder.get_blocks(USER_ID, 10, 20).await.unwrap();
    assert!(metadata.is_none());
    assert!(blocks.is_empty());
    finder.stop().await;
}

// Upstream: pkg/querier/blocks_finder_bucket_index_test.go::TestBucketIndexBlocksFinder_GetBlocks_BucketIndexIsCorrupted
#[tokio::test]
async fn test_bucket_index_blocks_finder_get_blocks_bucket_index_is_corrupted() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(dir.path()).unwrap();
    let finder = prepare_finder(&bucket).await;
    bucket
        .upload(
            &format!("{USER_ID}/{INDEX_COMPRESSED_FILENAME}"),
            Bytes::from_static(b"invalid}!"),
        )
        .await
        .unwrap();
    let err = finder.get_blocks(USER_ID, 10, 20).await.unwrap_err();
    assert!(err.is_index_corrupted(), "unexpected error: {err}");
    finder.stop().await;
}

// Upstream: pkg/querier/blocks_finder_bucket_index_test.go::TestBucketIndexBlocksFinder_GetBlocks_BucketIndexIsTooOld
#[tokio::test]
async fn test_bucket_index_blocks_finder_get_blocks_bucket_index_is_too_old() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(dir.path()).unwrap();
    let finder = prepare_finder(&bucket).await;
    let idx = Index {
        version: INDEX_VERSION_1,
        blocks: Blocks::default(),
        block_deletion_marks: BlockDeletionMarks::default(),
        updated_at: now() - 7200,
    };
    write_index(bucket.clone(), USER_ID, &idx).await.unwrap();
    let err = finder.get_blocks(USER_ID, 10, 20).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        new_bucket_index_too_old_error(idx.get_updated_at(), finder.cfg.max_stale_period)
    );
    finder.stop().await;
}

// Upstream: pkg/querier/blocks_finder_bucket_index_test.go::TestBlocksFinderBucketIndexErrMsgs
#[test]
fn test_blocks_finder_bucket_index_err_msgs() {
    assert_eq!(
        new_bucket_index_too_old_error(1_000_000_000, Duration::from_secs(3600)),
        "the bucket index is too old. It was last updated at 2001-09-09T01:46:40Z, which exceeds the maximum allowed staleness period of 1h0m0s (err-mimir-bucket-index-too-old)"
    );
}
