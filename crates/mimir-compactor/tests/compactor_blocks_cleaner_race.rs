#![allow(non_snake_case)]

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_compactor::blocks_cleaner::convert_bucket_index_to_metas_for_compaction_job_planning;
use mimir_storage::shipper::{BlockMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::bucketindex::{
    read_index, write_index, Block, BlockDeletionMark, BlockDeletionMarks, Blocks, Index,
};
use ulid::Ulid;

mod blocks_cleaner_common;
use blocks_cleaner_common::*;

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_RaceCondition_CleanerUpdatesBucketIndexWhileAnotherCleanerDeletesBlocks
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestBlocksCleaner_RaceCondition_CleanerUpdatesBucketIndexWhileAnotherCleanerDeletesBlocks()
{
    // Two cleaners really run concurrently here. The filesystem bucket (like Go's) rejects a second concurrent
    // upload of the same object ("upload already in progress ... retry"), so the race is emulated on an
    // in-memory bucket, where concurrent writers are fine.
    let bucket = mimir_storage::BucketClient::new_in_memory("test");
    let tenant = "user-1";
    let delay = Duration::from_secs(3600);
    let b1 = create_block(&bucket, tenant, 1, 10, 20, BTreeMap::new()).await;
    let b2 = create_block(&bucket, tenant, 2, 20, 30, BTreeMap::new()).await;
    create_deletion_mark(
        &bucket,
        tenant,
        b1,
        SystemTime::now() - delay - Duration::from_secs(60),
    )
    .await;

    let mut c1 = cleaner(bucket.clone(), cfg_provider());
    c1.cfg.deletion_delay = delay;
    let mut c2 = cleaner(bucket.clone(), cfg_provider());
    c2.cfg.deletion_delay = delay;

    // Emulate the two windows from the upstream test: one cleaner deletes the block while
    // the other is between listing markers and updating the index.
    let (r1, r2) = tokio::join!(c1.clean_user(tenant), c2.clean_user(tenant));
    r1.expect("cleaner 1");
    r2.expect("cleaner 2");

    let idx = read_index(&bucket, tenant).await.expect("index");
    assert!(idx.blocks.get_ulids().contains(&b2));
    if idx.blocks.get_ulids().contains(&b1) {
        assert!(idx.block_deletion_marks.get_ulids().contains(&b1));
    } else {
        assert!(!idx.block_deletion_marks.get_ulids().contains(&b1));
    }
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestBlocksCleaner_instrumentBucketIndexUpdate
#[tokio::test]
async fn TestBlocksCleaner_instrumentBucketIndexUpdate() {
    let (_dir, bucket, _) = temp_bucket();
    let idx = Index {
        updated_at: 1,
        ..Default::default()
    };
    write_index(&bucket, "user-1", &idx)
        .await
        .expect("write index");
    let mut c = cleaner(bucket.clone(), cfg_provider());
    let users = c.refresh_owned_users().await.expect("users");
    c.instrument_bucket_index_update(&users.all).await;
    assert_eq!(
        c.metrics
            .tenant_bucket_index_last_update
            .with_label_values(&["user-1"])
            .get(),
        1.0
    );
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestConvertBucketIndexToMetasForCompactionJobPlanning
#[test]
fn TestConvertBucketIndexToMetasForCompactionJobPlanning() {
    let two_hours = 2 * 3600 * 1000;
    let mk = |n: u8, labels: &[(&str, &str)], shard: &str| Block {
        id: id(n),
        min_time: 0,
        max_time: two_hours,
        compactor_shard_id: shard.to_string(),
        labels: labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
        ..Default::default()
    };
    let meta = |n: u8, labels: &[(&str, &str)]| {
        let mut m = meta(id(n), 0, two_hours);
        m.thanos.labels = labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        m
    };

    type Case<'a> = (&'a str, Index, Vec<(Ulid, BlockMeta)>);
    let cases: Vec<Case<'_>> = vec![
        ("empty", Index::default(), vec![]),
        (
            "basic",
            Index {
                blocks: Blocks(vec![mk(1, &[], "")]),
                ..Default::default()
            },
            vec![(id(1), meta(1, &[]))],
        ),
        (
            "adopt shard ID",
            Index {
                blocks: Blocks(vec![mk(1, &[], "78")]),
                ..Default::default()
            },
            vec![(id(1), meta(1, &[("__compactor_shard_id__", "78")]))],
        ),
        (
            "use labeled shard ID",
            Index {
                blocks: Blocks(vec![mk(1, &[("__compactor_shard_id__", "3")], "")]),
                ..Default::default()
            },
            vec![(id(1), meta(1, &[("__compactor_shard_id__", "3")]))],
        ),
        (
            "don't overwrite labeled shard ID",
            Index {
                blocks: Blocks(vec![mk(1, &[("__compactor_shard_id__", "3")], "78")]),
                ..Default::default()
            },
            vec![(id(1), meta(1, &[("__compactor_shard_id__", "3")]))],
        ),
        (
            "honor deletion marks",
            Index {
                blocks: Blocks(vec![mk(14, &[], "")]),
                block_deletion_marks: BlockDeletionMarks(vec![BlockDeletionMark {
                    id: id(14),
                    deletion_time: 0,
                }]),
                ..Default::default()
            },
            vec![],
        ),
        (
            "excess deletes",
            Index {
                blocks: Blocks(vec![mk(14, &[], "")]),
                block_deletion_marks: BlockDeletionMarks(vec![
                    BlockDeletionMark {
                        id: id(15),
                        deletion_time: 0,
                    },
                    BlockDeletionMark {
                        id: id(16),
                        deletion_time: 0,
                    },
                ]),
                ..Default::default()
            },
            vec![(id(14), meta(14, &[]))],
        ),
    ];

    for (name, idx, expected) in cases {
        let got = convert_bucket_index_to_metas_for_compaction_job_planning(&idx);
        let got: HashMap<Ulid, BlockMeta> = got.into_iter().collect();
        let expected: HashMap<Ulid, BlockMeta> = expected.into_iter().collect();
        assert_eq!(got, expected, "{name}");
    }
}

// Upstream: pkg/compactor/blocks_cleaner_test.go::TestStalePartialBlockLastModifiedTime
#[tokio::test]
async fn TestStalePartialBlockLastModifiedTime() {
    let (_dir, bucket, dir) = temp_bucket();
    let now = SystemTime::now();
    let object_time = now - Duration::from_secs(3600);
    let object_time =
        UNIX_EPOCH + Duration::from_secs(object_time.duration_since(UNIX_EPOCH).unwrap().as_secs());
    let b1 = create_block(&bucket, "user", 1, 1, 2, BTreeMap::new()).await;
    for f in [META_FILENAME, "index", "chunks/000001"] {
        let p = dir.join("user").join(b1.to_string()).join(f);
        let f = std::fs::File::options().write(true).open(&p).expect("open");
        f.set_modified(object_time).expect("set mtime");
    }
    let empty = Ulid::nil();
    for (cutoff, expected) in [
        (object_time - Duration::from_secs(1), None),
        (object_time, Some(object_time)),
        (object_time + Duration::from_secs(1), Some(object_time)),
    ] {
        let mut c = cleaner(bucket.clone(), cfg_provider());
        c.supports_updated_at_iter = true;
        assert_eq!(
            c.stale_partial_block_last_modified_time(b1, &bucket.for_user("user"), cutoff)
                .await
                .expect("mtime"),
            expected
        );
        c.supports_updated_at_iter = false;
        assert_eq!(
            c.stale_partial_block_last_modified_time(b1, &bucket.for_user("user"), cutoff)
                .await
                .expect("mtime"),
            expected
        );
    }
    let c = cleaner(bucket.clone(), cfg_provider());
    assert_eq!(
        c.stale_partial_block_last_modified_time(empty, &bucket.for_user("user"), object_time)
            .await
            .expect("mtime"),
        None
    );
}
