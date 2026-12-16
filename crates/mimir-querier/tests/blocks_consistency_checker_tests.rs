#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/blocks_consistency_checker.go.

use std::time::{SystemTime, UNIX_EPOCH};

use mimir_querier::blocks_consistency_checker::BlocksConsistency;
use mimir_storage::tsdb_blocks::bucketindex::{Block, Blocks};
use prometheus::core::Metric;
use ulid::Ulid;

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn block(id: Ulid, uploaded_at: i64) -> Block {
    Block {
        id,
        uploaded_at,
        ..Block::default()
    }
}

fn sorted(mut ids: Vec<Ulid>) -> Vec<Ulid> {
    ids.sort();
    ids
}

fn run_case(
    now: i64,
    grace_secs: i64,
    known: Blocks,
    attempts: &[&[Ulid]],
    expected_missing: &[Ulid],
) {
    let registry = prometheus::Registry::new();
    let consistency = BlocksConsistency::new(
        std::time::Duration::from_secs(grace_secs as u64),
        Some(&registry),
    );
    let mut tracker = consistency.new_tracker(&known, None);
    let mut missing = Blocks::default();
    for attempt in attempts {
        missing = tracker.check(attempt);
    }
    tracker.complete();

    assert_eq!(
        sorted(missing.get_ulids()),
        sorted(expected_missing.to_vec())
    );
    assert_eq!(consistency.checks_total.get(), 1.0);
    let expected_failed = if expected_missing.is_empty() {
        0.0
    } else {
        1.0
    };
    assert_eq!(
        consistency.checks_failed.get(),
        expected_failed,
        "now={now}"
    );
}

// Upstream: pkg/querier/blocks_consistency_checker_test.go::TestBlocksConsistencyTracker_Check
#[test]
fn test_blocks_consistency_tracker_check() {
    let now = now_unix();
    let grace = 10 * 60;
    let block1 = Ulid::from_parts((now - grace * 2) as u64 * 1000, 0);
    let block2 = Ulid::from_parts((now - grace * 3) as u64 * 1000, 0);
    let block3 = Ulid::from_parts((now - grace * 4) as u64 * 1000, 0);
    let old = now - 3600;

    run_case(now, grace, Blocks::default(), &[&[]], &[]);
    run_case(
        now,
        grace,
        Blocks(vec![block(block1, old), block(block2, old)]),
        &[&[block1, block2]],
        &[],
    );
    run_case(
        now,
        grace,
        Blocks(vec![block(block1, old), block(block2, old)]),
        &[&[block1, block2]],
        &[],
    );
    run_case(
        now,
        grace,
        Blocks(vec![block(block1, old), block(block2, old)]),
        &[&[block1, block2, block3]],
        &[],
    );
    run_case(
        now,
        grace,
        Blocks(vec![
            block(block1, old),
            block(block2, old),
            block(block3, old),
        ]),
        &[&[block1, block3]],
        &[block2],
    );
    run_case(
        now,
        grace,
        Blocks(vec![
            block(block1, old),
            block(block2, old),
            block(block3, now - grace + 60),
        ]),
        &[&[block1, block2]],
        &[],
    );
    run_case(
        now,
        grace,
        Blocks(vec![block(block1, old), block(block2, old)]),
        &[&[block1], &[block2]],
        &[],
    );
    run_case(
        now,
        grace,
        Blocks(vec![block(block1, old), block(block2, old)]),
        &[&[block1], &[block1, block2]],
        &[],
    );
}
