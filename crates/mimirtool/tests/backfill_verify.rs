#![allow(clippy::unwrap_used)]
use mimirtool::backfill::verify::{
    deterministic_ulid, report::Report, BlockRef, BlockVerifier, DuplicateDayVerifier, Failure,
    MetaCheckVerifier, OverlappingBlockVerifier, SingleUTCDayVerifier, WellFormedVerifier,
};

const DAY: i64 = 86_400_000;
const VALID_FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/testdata/verify/valid");

fn block_ref_at(seed: u64, day: i64) -> BlockRef {
    let id = deterministic_ulid(seed);
    BlockRef::new(
        format!("/blocks/{id}"),
        mimirtool::backfill::verify::BlockMeta {
            ulid: id,
            min_time: day * DAY,
            max_time: (day + 1) * DAY,
            version: 1,
            ..Default::default()
        },
    )
}

fn block_ref_span(seed: u64, min_time: i64, max_time: i64) -> BlockRef {
    let id = deterministic_ulid(seed);
    BlockRef::new(
        format!("/blocks/{id}"),
        mimirtool::backfill::verify::BlockMeta {
            ulid: id,
            min_time,
            max_time,
            version: 1,
            ..Default::default()
        },
    )
}

fn with_shard(mut block: BlockRef, shard: &str) -> BlockRef {
    block
        .meta
        .thanos
        .labels
        .insert("__compactor_shard_id__".to_string(), shard.to_string());
    block
}

fn failure_ulids(failures: &[Failure]) -> Vec<String> {
    failures.iter().map(|f| f.block_ulid.clone()).collect()
}

fn failure_messages(failures: &[Failure]) -> Vec<String> {
    failures.iter().map(|f| f.err.clone()).collect()
}

fn failure_shards(failures: &[Failure]) -> Vec<String> {
    failures.iter().map(|f| f.shard.clone()).collect()
}

fn verify_duplicate_days(refs: &[BlockRef]) -> (Vec<Failure>, Option<String>) {
    let mut report = Report::new(refs.len());
    let err = DuplicateDayVerifier::new()
        .verify_batch(refs, &mut report)
        .err();
    (report.failures(), err)
}

fn verify_duplicate_days_pass(refs: &[BlockRef]) {
    let (failures, err) = verify_duplicate_days(refs);
    assert_eq!(err, None);
    assert!(failures.is_empty());
}

fn verify_duplicate_days_fail(refs: &[BlockRef]) -> Vec<Failure> {
    let (failures, err) = verify_duplicate_days(refs);
    assert!(
        err.is_some(),
        "collisions must be reported as a summary verdict"
    );
    assert!(!failures.is_empty());
    failures
}

fn verify_overlaps(refs: &[BlockRef]) -> (Vec<Failure>, Option<String>) {
    let mut report = Report::new(refs.len());
    let err = OverlappingBlockVerifier::new()
        .verify_batch(refs, &mut report)
        .err();
    (report.failures(), err)
}

fn verify_overlaps_pass(refs: &[BlockRef]) {
    let (failures, err) = verify_overlaps(refs);
    assert_eq!(err, None);
    assert!(failures.is_empty());
}

fn verify_overlaps_fail(refs: &[BlockRef]) -> Vec<Failure> {
    let (failures, err) = verify_overlaps(refs);
    assert!(
        err.is_some(),
        "overlaps must be reported as a summary verdict"
    );
    assert!(!failures.is_empty());
    failures
}

fn new_meta_for_meta_check() -> mimirtool::backfill::verify::BlockMeta {
    mimirtool::backfill::verify::BlockMeta {
        ulid: deterministic_ulid(1),
        min_time: 1_000,
        max_time: 2_000,
        version: 1,
        thanos: mimirtool::backfill::verify::ThanosMeta {
            files: vec![
                mimirtool::backfill::verify::FileMeta {
                    rel_path: "index".into(),
                    size_bytes: 1,
                },
                mimirtool::backfill::verify::FileMeta {
                    rel_path: "chunks/000001".into(),
                    size_bytes: 1,
                },
            ],
            ..Default::default()
        },
    }
}

fn copy_valid_block(dst: &std::path::Path) {
    std::fs::create_dir_all(dst.join("chunks")).unwrap();
    for file in ["meta.json", "index", "chunks/000001"] {
        std::fs::copy(format!("{VALID_FIXTURE}/{file}"), dst.join(file)).unwrap();
    }
}

fn corrupt_chunk_segment(dir: &std::path::Path) {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join("chunks/000001"))
        .unwrap();
    file.set_len(10).unwrap();
}

fn mangle_index(dir: &std::path::Path) {
    use std::io::{Seek, SeekFrom, Write};
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.join("index"))
        .unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(&[0u8; 100]).unwrap();
}

fn flip_chunk_byte(dir: &std::path::Path, offset: u64) {
    use std::io::{Read, Seek, SeekFrom, Write};
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("chunks/000001"))
        .unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(&[byte[0] ^ 0x01]).unwrap();
}

// Upstream: pkg/mimirtool/backfill/verify/singleutcday_test.go::TestSingleUTCDayVerifier_Header
#[test]
#[allow(non_snake_case)]
fn TestSingleUTCDayVerifier_Header() {
    const HOUR: i64 = 3_600_000;
    let cases: &[(&str, i64, i64, &str)] = &[
        ("aligned_24h_day_0", 0, DAY, ""),
        ("aligned_24h_day_10", 10 * DAY, 11 * DAY, ""),
        ("aligned_24h_day_1", DAY, 2 * DAY, ""),
        ("sparse_same_day", 30 * 60 * 1000, 85_500_000, ""),
        ("two_hour_not_crossing_midnight", 0, 2 * HOUR, ""),
        (
            "two_hour_crossing_midnight",
            DAY - HOUR,
            DAY + HOUR,
            "spans multiple UTC days",
        ),
        (
            "twelve_hour_offset_block",
            10 * DAY + 12 * HOUR,
            11 * DAY + 12 * HOUR,
            "spans multiple UTC days",
        ),
        (
            "one_ms_past_boundary",
            DAY - 1,
            DAY + 1,
            "spans multiple UTC days",
        ),
        ("empty_range", 1000, 1000, "empty or inverted"),
        ("inverted_range", 2000, 1000, "empty or inverted"),
    ];
    let verifier = SingleUTCDayVerifier::new();
    for (name, min_time, max_time, want_err_contains) in cases {
        let meta = mimirtool::backfill::verify::BlockMeta {
            ulid: deterministic_ulid((*min_time + 1).max(0) as u64),
            min_time: *min_time,
            max_time: *max_time,
            version: 1,
            ..Default::default()
        };
        let err = verifier.verify("", &meta);
        if want_err_contains.is_empty() {
            assert!(err.is_ok(), "{name}: {err:?}");
        } else {
            let err = err
                .err()
                .unwrap_or_else(|| panic!("{name}: expected error"));
            assert!(err.contains(want_err_contains), "{name}: {err}");
        }
    }
}

// Upstream: pkg/mimirtool/backfill/verify/metacheck_test.go::TestMetaCheckVerifier_ValidBlock
#[test]
#[allow(non_snake_case)]
fn TestMetaCheckVerifier_ValidBlock() {
    let verifier = MetaCheckVerifier::new();
    assert!(BlockVerifier::verify(&verifier, "", &new_meta_for_meta_check()).is_ok());
}

// Upstream: pkg/mimirtool/backfill/verify/metacheck_test.go::TestMetaCheckVerifier_Name
#[test]
#[allow(non_snake_case)]
fn TestMetaCheckVerifier_Name() {
    let verifier = MetaCheckVerifier::new();
    assert_eq!(BlockVerifier::name(&verifier), "meta-check");
}

// Upstream: pkg/mimirtool/backfill/verify/metacheck_test.go::TestMetaCheckVerifier_RejectsDownsampled
#[test]
#[allow(non_snake_case)]
fn TestMetaCheckVerifier_RejectsDownsampled() {
    let mut meta = new_meta_for_meta_check();
    meta.thanos.downsample.resolution = 300_000;
    let err = BlockVerifier::verify(&MetaCheckVerifier::new(), "", &meta)
        .err()
        .unwrap();
    assert!(err.contains("downsampled"));
}

// Upstream: pkg/mimirtool/backfill/verify/metacheck_test.go::TestMetaCheckVerifier_RejectsUnknownLabel
#[test]
#[allow(non_snake_case)]
fn TestMetaCheckVerifier_RejectsUnknownLabel() {
    let mut meta = new_meta_for_meta_check();
    meta.thanos
        .labels
        .insert("custom_label".into(), "value".into());
    let err = BlockVerifier::verify(&MetaCheckVerifier::new(), "", &meta)
        .err()
        .unwrap();
    assert!(err.contains("unsupported external label: custom_label"));
}

// Upstream: pkg/mimirtool/backfill/verify/metacheck_test.go::TestMetaCheckVerifier_RejectsBadFilePath
#[test]
#[allow(non_snake_case)]
fn TestMetaCheckVerifier_RejectsBadFilePath() {
    let mut meta = new_meta_for_meta_check();
    meta.thanos.files = vec![mimirtool::backfill::verify::FileMeta {
        rel_path: "weird/path".into(),
        size_bytes: 1,
    }];
    let err = BlockVerifier::verify(&MetaCheckVerifier::new(), "", &meta)
        .err()
        .unwrap();
    assert!(err.contains("file with invalid path"));
}

// Upstream: pkg/mimirtool/backfill/verify/metacheck_test.go::TestMetaCheckVerifier_RejectsFutureTime
#[test]
#[allow(non_snake_case)]
fn TestMetaCheckVerifier_RejectsFutureTime() {
    let mut meta = new_meta_for_meta_check();
    meta.max_time = chrono::Utc::now().timestamp_millis() + 3_600_000;
    let err = BlockVerifier::verify(&MetaCheckVerifier::new(), "", &meta)
        .err()
        .unwrap();
    assert!(err.contains("greater than the present"));
}

// Upstream: pkg/mimirtool/backfill/verify/wellformed_test.go::TestWellFormedVerifier_ValidBlock
#[test]
#[allow(non_snake_case)]
fn TestWellFormedVerifier_ValidBlock() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("block");
    copy_valid_block(&dir);
    let meta = mimirtool::backfill::verify::read_meta_from_dir(dir.to_str().unwrap()).unwrap();

    assert_eq!(
        WellFormedVerifier::new(true).verify(dir.to_str().unwrap(), &meta),
        Ok(())
    );
    assert_eq!(
        WellFormedVerifier::new(false).verify(dir.to_str().unwrap(), &meta),
        Ok(())
    );
}

// Upstream: pkg/mimirtool/backfill/verify/wellformed_test.go::TestWellFormedVerifier_TruncatedChunk
#[test]
#[allow(non_snake_case)]
fn TestWellFormedVerifier_TruncatedChunk() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("block");
    copy_valid_block(&dir);
    corrupt_chunk_segment(&dir);
    let meta = mimirtool::backfill::verify::read_meta_from_dir(dir.to_str().unwrap()).unwrap();

    let err = WellFormedVerifier::new(true)
        .verify(dir.to_str().unwrap(), &meta)
        .err()
        .unwrap();
    assert!(err.contains("well-formed check failed"));
}

// Upstream: pkg/mimirtool/backfill/verify/wellformed_test.go::TestWellFormedVerifier_MangledIndex
#[test]
#[allow(non_snake_case)]
fn TestWellFormedVerifier_MangledIndex() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("block");
    copy_valid_block(&dir);
    mangle_index(&dir);
    let meta = mimirtool::backfill::verify::read_meta_from_dir(dir.to_str().unwrap()).unwrap();

    assert!(WellFormedVerifier::new(true)
        .verify(dir.to_str().unwrap(), &meta)
        .is_err());
    assert!(WellFormedVerifier::new(false)
        .verify(dir.to_str().unwrap(), &meta)
        .is_err());
}

// Upstream: pkg/mimirtool/backfill/verify/wellformed_test.go::TestWellFormedVerifier_ChecksumMismatch_trueFailsfalsePasses
#[test]
#[allow(non_snake_case)]
fn TestWellFormedVerifier_ChecksumMismatch_trueFailsfalsePasses() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("block");
    copy_valid_block(&dir);
    flip_chunk_byte(&dir, 10);
    let meta = mimirtool::backfill::verify::read_meta_from_dir(dir.to_str().unwrap()).unwrap();

    assert!(WellFormedVerifier::new(true)
        .verify(dir.to_str().unwrap(), &meta)
        .is_err());
    assert_eq!(
        WellFormedVerifier::new(false).verify(dir.to_str().unwrap(), &meta),
        Ok(())
    );
}

// Upstream: pkg/mimirtool/backfill/verify/duplicateday_test.go::TestDuplicateDayVerifier_Verify
#[test]
#[allow(non_snake_case)]
fn TestDuplicateDayVerifier_Verify() {
    // empty_batch_passes
    verify_duplicate_days_pass(&[]);
    verify_duplicate_days_pass(&Vec::new());

    // single_block_passes
    verify_duplicate_days_pass(&[block_ref_at(1, 0)]);

    // distinct_days_pass
    verify_duplicate_days_pass(&[block_ref_at(1, 0), block_ref_at(2, 1)]);

    // summary_verdict_is_bounded_and_counts_collisions
    {
        let refs = vec![
            block_ref_at(1, 0),
            block_ref_at(2, 0),
            block_ref_at(3, 0),
            block_ref_at(4, 4),
            block_ref_at(5, 4),
        ];
        let (_, err) = verify_duplicate_days(&refs);
        let err = err.unwrap();
        assert_eq!(
            err,
            "5 block(s) share a UTC day with another block, across 2 day(s)"
        );
        for r in &refs {
            assert!(
                !err.contains(&r.meta.ulid),
                "the verdict must not enumerate blocks"
            );
        }
    }

    // same_day_records_one_failure_per_block
    {
        let r1 = block_ref_at(1, 5);
        let r2 = block_ref_at(2, 5);
        let failures = verify_duplicate_days_fail(&[r1.clone(), r2.clone()]);
        assert_eq!(failures.len(), 2);
        assert_eq!(
            failure_ulids(&failures),
            vec![r1.meta.ulid.clone(), r2.meta.ulid.clone()]
        );
        for f in &failures {
            assert_eq!(f.check, "duplicate-day");
            assert!(f.err.contains("covers UTC day 1970-01-06"));
            assert!(f.err.contains("covered by 1 other block(s)"));
        }
        assert_eq!(failures[0].block_dir, r1.dir);
    }

    // failure_message_does_not_name_peers
    {
        let r1 = block_ref_at(1, 0);
        let r2 = block_ref_at(2, 0);
        for msg in failure_messages(&verify_duplicate_days_fail(&[r1.clone(), r2.clone()])) {
            assert!(!msg.contains(&r1.meta.ulid));
            assert!(!msg.contains(&r2.meta.ulid));
        }
    }

    // blocks_within_a_day_reported_in_ulid_order
    {
        let r1 = block_ref_at(10, 0);
        let r2 = block_ref_at(20, 0);
        let r3 = block_ref_at(30, 0);
        let failures = verify_duplicate_days_fail(&[r3.clone(), r1.clone(), r2.clone()]);
        let mut want = vec![
            r1.meta.ulid.clone(),
            r2.meta.ulid.clone(),
            r3.meta.ulid.clone(),
        ];
        want.sort();
        assert_eq!(failure_ulids(&failures), want);
        for msg in failure_messages(&failures) {
            assert!(msg.contains("covered by 2 other block(s)"));
        }
    }

    // multiple_collision_groups_day_ascending
    {
        let refs = vec![
            block_ref_at(100, 2),
            block_ref_at(101, 2),
            block_ref_at(200, 7),
            block_ref_at(201, 7),
            block_ref_at(202, 7),
            block_ref_at(300, 5),
        ];
        let failures = verify_duplicate_days_fail(&refs);
        assert_eq!(
            failures.len(),
            5,
            "the single-block day must not be reported"
        );
        assert!(!failure_ulids(&failures).contains(&deterministic_ulid(300)));
        let msgs = failure_messages(&failures);
        for msg in &msgs[..2] {
            assert!(msg.contains("covers UTC day 1970-01-03"));
        }
        for msg in &msgs[2..] {
            assert!(msg.contains("covers UTC day 1970-01-08"));
        }
    }

    // deterministic_across_input_order
    {
        let refs1 = vec![
            block_ref_at(1, 0),
            block_ref_at(2, 0),
            block_ref_at(3, 3),
            block_ref_at(4, 3),
        ];
        let refs2 = vec![
            refs1[3].clone(),
            refs1[1].clone(),
            refs1[2].clone(),
            refs1[0].clone(),
        ];
        assert_eq!(
            verify_duplicate_days_fail(&refs1),
            verify_duplicate_days_fail(&refs2)
        );
    }

    // same_day_same_shard_flagged
    {
        let failures = verify_duplicate_days_fail(&[
            with_shard(block_ref_at(1, 0), "1_of_4"),
            with_shard(block_ref_at(2, 0), "1_of_4"),
        ]);
        assert_eq!(failures.len(), 2);
        for f in &failures {
            assert_eq!(f.shard, "1_of_4");
            assert!(f
                .err
                .contains("block in shard 1_of_4 covers UTC day 1970-01-01"));
            assert!(f.err.contains("covered by 1 other block(s)"));
        }
    }

    // same_day_different_shards_pass
    verify_duplicate_days_pass(&[
        with_shard(block_ref_at(1, 0), "1_of_4"),
        with_shard(block_ref_at(2, 0), "2_of_4"),
    ]);

    // unsharded_and_sharded_same_day_flagged
    {
        let (failures, err) =
            verify_duplicate_days(&[with_shard(block_ref_at(2, 0), "1_of_4"), block_ref_at(1, 0)]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) share a UTC day with another block, across 1 day(s)"
        );
        assert_eq!(failure_shards(&failures), vec!["", "1_of_4"]);
        assert_eq!(failure_messages(&failures), vec![
            "unsharded block covers UTC day 1970-01-01, which mixes unsharded and sharded blocks",
            "block in shard 1_of_4 covers UTC day 1970-01-01, which mixes unsharded and sharded blocks",
        ]);
    }

    // mixed_shard_counts_same_day_flagged
    {
        let (failures, err) = verify_duplicate_days(&[
            with_shard(block_ref_at(1, 0), "1_of_4"),
            with_shard(block_ref_at(2, 0), "1_of_2"),
        ]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) share a UTC day with another block, across 1 day(s)"
        );
        assert_eq!(failure_shards(&failures), vec!["1_of_2", "1_of_4"]);
        assert_eq!(failure_messages(&failures), vec![
            "block in shard 1_of_2 covers UTC day 1970-01-01, which mixes 2 different shard counts between 2 and 4",
            "block in shard 1_of_4 covers UTC day 1970-01-01, which mixes 2 different shard counts between 2 and 4",
        ]);

        let (failures, err) = verify_duplicate_days(&[
            with_shard(block_ref_at(1, 0), "4_of_4"),
            with_shard(block_ref_at(2, 0), "2_of_4"),
            with_shard(block_ref_at(3, 0), "2_of_2"),
            with_shard(block_ref_at(4, 0), "1_of_4"),
            with_shard(block_ref_at(5, 0), "3_of_4"),
            with_shard(block_ref_at(6, 0), "1_of_2"),
        ]);
        assert_eq!(
            err.unwrap(),
            "6 block(s) share a UTC day with another block, across 1 day(s)"
        );
        assert_eq!(
            failure_shards(&failures),
            vec!["1_of_2", "2_of_2", "1_of_4", "2_of_4", "3_of_4", "4_of_4"]
        );
    }

    // same_count_distinct_ids_pass
    verify_duplicate_days_pass(&[
        with_shard(block_ref_at(1, 0), "1_of_4"),
        with_shard(block_ref_at(2, 0), "2_of_4"),
        with_shard(block_ref_at(3, 0), "3_of_4"),
        with_shard(block_ref_at(4, 0), "4_of_4"),
    ]);

    // same_count_repeated_id_flags_only_repeats
    {
        let r1 = with_shard(block_ref_at(1, 0), "1_of_2");
        let r2 = with_shard(block_ref_at(2, 0), "1_of_2");
        let r3 = with_shard(block_ref_at(3, 0), "2_of_2");
        let (failures, err) = verify_duplicate_days(&[r3, r2.clone(), r1.clone()]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) share a UTC day with another block, across 1 day(s)"
        );
        assert_eq!(
            failure_ulids(&failures),
            vec![r1.meta.ulid.clone(), r2.meta.ulid.clone()]
        );
        assert_eq!(failure_messages(&failures), vec![
            "block in shard 1_of_2 covers UTC day 1970-01-01, which is also covered by 1 other block(s)",
            "block in shard 1_of_2 covers UTC day 1970-01-01, which is also covered by 1 other block(s)",
        ]);
    }

    // sharding_differs_across_days_passes
    verify_duplicate_days_pass(&[
        block_ref_at(1, 0),
        with_shard(block_ref_at(2, 1), "1_of_2"),
        with_shard(block_ref_at(3, 1), "2_of_2"),
        with_shard(block_ref_at(4, 2), "1_of_4"),
    ]);
    verify_duplicate_days_pass(&[with_shard(block_ref_at(1, 0), "3_of_4")]);

    // malformed_shard_label_counts_as_unsharded
    {
        let (failures, err) = verify_duplicate_days(&[
            with_shard(block_ref_at(1, 0), "not-a-shard"),
            with_shard(block_ref_at(2, 0), "1_of_2"),
        ]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) share a UTC day with another block, across 1 day(s)"
        );
        assert_eq!(failure_shards(&failures), vec!["", "1_of_2"]);
        for msg in failure_messages(&failures) {
            assert!(msg.contains("which mixes unsharded and sharded blocks"));
        }
    }

    // shard_ids_ordered_numerically
    {
        let (failures, err) = verify_duplicate_days(&[
            with_shard(block_ref_at(1, 0), "10_of_16"),
            with_shard(block_ref_at(2, 0), "10_of_16"),
            with_shard(block_ref_at(3, 0), "2_of_16"),
            with_shard(block_ref_at(4, 0), "2_of_16"),
        ]);
        assert_eq!(
            err.unwrap(),
            "4 block(s) share a UTC day with another block, across 1 day(s)"
        );
        assert_eq!(
            failure_shards(&failures),
            vec!["2_of_16", "2_of_16", "10_of_16", "10_of_16"]
        );
    }

    // mixed_day_deterministic_across_input_order
    {
        let refs1 = vec![
            block_ref_at(1, 0),
            with_shard(block_ref_at(2, 0), "1_of_2"),
            with_shard(block_ref_at(3, 0), "1_of_4"),
            with_shard(block_ref_at(4, 3), "1_of_2"),
            with_shard(block_ref_at(5, 3), "1_of_4"),
        ];
        let refs2 = vec![
            refs1[4].clone(),
            refs1[2].clone(),
            refs1[0].clone(),
            refs1[3].clone(),
            refs1[1].clone(),
        ];
        assert_eq!(
            verify_duplicate_days_fail(&refs1),
            verify_duplicate_days_fail(&refs2)
        );
    }

    // mixed_day_messages_stay_bounded
    {
        let n = 1000u64;
        let mut refs = Vec::new();
        for i in 0..n {
            let mut block = block_ref_at(i, 0);
            if i % 2 == 1 {
                block = with_shard(block, "1_of_2");
            }
            refs.push(block);
        }
        let (failures, err) = verify_duplicate_days(&refs);
        assert_eq!(
            err.unwrap(),
            "1000 block(s) share a UTC day with another block, across 1 day(s)"
        );
        assert_eq!(failures.len(), n as usize);
        for (i, msg) in failure_messages(&failures).iter().enumerate() {
            assert!(
                msg.len() < 150,
                "per-block message must not grow with batch size"
            );
            assert!(!msg.contains(&failures[i].block_ulid));
        }
    }

    // same_day_collision_in_two_shards_counts_one_day
    {
        let a1 = with_shard(block_ref_at(1, 3), "1_of_2");
        let a2 = with_shard(block_ref_at(2, 3), "1_of_2");
        let b1 = with_shard(block_ref_at(3, 3), "2_of_2");
        let b2 = with_shard(block_ref_at(4, 3), "2_of_2");
        let (failures, err) =
            verify_duplicate_days(&[b2.clone(), a2.clone(), b1.clone(), a1.clone()]);
        assert_eq!(
            err.unwrap(),
            "4 block(s) share a UTC day with another block, across 1 day(s)"
        );
        assert_eq!(
            failure_ulids(&failures),
            vec![
                a1.meta.ulid.clone(),
                a2.meta.ulid.clone(),
                b1.meta.ulid.clone(),
                b2.meta.ulid.clone(),
            ]
        );
    }
}

// Upstream: pkg/mimirtool/backfill/verify/overlappingblock_test.go::TestOverlappingBlockVerifier_Verify
#[test]
#[allow(non_snake_case)]
fn TestOverlappingBlockVerifier_Verify() {
    // empty_batch_passes
    verify_overlaps_pass(&[]);
    verify_overlaps_pass(&Vec::new());

    // single_block_passes
    verify_overlaps_pass(&[block_ref_span(1, 0, 100)]);

    // disjoint_gapped_blocks_pass
    verify_overlaps_pass(&[block_ref_span(1, 0, 100), block_ref_span(2, 200, 300)]);

    // exactly_touching_blocks_pass
    verify_overlaps_pass(&[block_ref_span(1, 0, 100), block_ref_span(2, 100, 200)]);

    // summary_verdict_is_bounded_and_counts_regions
    {
        let refs = vec![
            block_ref_span(1, 0, 10),
            block_ref_span(2, 5, 15),
            block_ref_span(3, 12, 20),
            block_ref_span(4, 1000, 1100),
            block_ref_span(5, 1050, 1150),
            block_ref_span(6, 500, 600),
        ];
        let (_, err) = verify_overlaps(&refs);
        let err = err.unwrap();
        assert_eq!(err, "5 block(s) overlap another block, across 2 region(s)");
        for r in &refs {
            assert!(
                !err.contains(&r.meta.ulid),
                "the verdict must not enumerate blocks"
            );
        }
    }

    // overlapping_pair_records_one_failure_per_block
    {
        let r1 = block_ref_span(1, 0, 21_600_000);
        let r2 = block_ref_span(2, 18_000_000, 39_600_000);
        let failures = verify_overlaps_fail(&[r2.clone(), r1.clone()]);
        assert_eq!(failures.len(), 2);
        assert_eq!(
            failure_ulids(&failures),
            vec![r1.meta.ulid.clone(), r2.meta.ulid.clone()]
        );
        for f in &failures {
            assert_eq!(f.check, "overlapping-block");
            assert!(f
                .err
                .contains("overlaps 1 other block(s) in region [0, 39600000)"));
        }
        assert_eq!(failures[0].block_dir, r1.dir);
        assert!(failures[0]
            .err
            .contains("block [minTime=0, maxTime=21600000)"));
        assert!(failures[1]
            .err
            .contains("block [minTime=18000000, maxTime=39600000)"));
    }

    // failure_message_does_not_name_peers
    {
        let r1 = block_ref_span(1, 0, 100);
        let r2 = block_ref_span(2, 50, 150);
        for msg in failure_messages(&verify_overlaps_fail(&[r1.clone(), r2.clone()])) {
            assert!(!msg.contains(&r1.meta.ulid));
            assert!(!msg.contains(&r2.meta.ulid));
        }
    }

    // nested_range_reports_outer_bounds
    {
        let outer = block_ref_span(1, 0, DAY);
        let inner = block_ref_span(2, 21_600_000, 43_200_000);
        let failures = verify_overlaps_fail(&[inner, outer]);
        assert_eq!(failures.len(), 2);
        for msg in failure_messages(&failures) {
            assert!(msg.contains("region [0, 86400000)"));
        }
    }

    // exact_duplicate_ranges_reported_in_ulid_order
    {
        let r1 = block_ref_span(1, 0, 100);
        let r2 = block_ref_span(2, 0, 100);
        let failures = verify_overlaps_fail(&[r2.clone(), r1.clone()]);
        let mut want = vec![r1.meta.ulid.clone(), r2.meta.ulid.clone()];
        want.sort();
        assert_eq!(failure_ulids(&failures), want);
    }

    // transitive_chain_shares_one_region
    {
        let a = block_ref_span(1, 0, 10);
        let b = block_ref_span(2, 5, 15);
        let c = block_ref_span(3, 12, 20);
        let failures = verify_overlaps_fail(&[c, a, b]);
        assert_eq!(failures.len(), 3);
        for msg in failure_messages(&failures) {
            assert!(msg.contains("region [0, 20)"));
            assert!(msg.contains("overlaps 2 other block(s)"));
        }
    }

    // independent_regions_and_loner_excluded
    {
        let region_a1 = block_ref_span(1, 0, 100);
        let region_a2 = block_ref_span(2, 50, 150);
        let region_b1 = block_ref_span(3, 1000, 1100);
        let region_b2 = block_ref_span(4, 1050, 1150);
        let loner = block_ref_span(5, 500, 600);
        let failures = verify_overlaps_fail(&[
            region_b2.clone(),
            loner.clone(),
            region_a1.clone(),
            region_b1.clone(),
            region_a2.clone(),
        ]);
        assert_eq!(
            failure_ulids(&failures),
            vec![
                region_a1.meta.ulid.clone(),
                region_a2.meta.ulid.clone(),
                region_b1.meta.ulid.clone(),
                region_b2.meta.ulid.clone(),
            ]
        );
        assert!(!failure_ulids(&failures).contains(&loner.meta.ulid));
        let msgs = failure_messages(&failures);
        assert!(msgs[0].contains("region [0, 150)"));
        assert!(msgs[2].contains("region [1000, 1150)"));
    }

    // deterministic_across_input_order
    {
        let refs1 = vec![
            block_ref_span(1, 0, 100),
            block_ref_span(2, 50, 150),
            block_ref_span(3, 1000, 1100),
            block_ref_span(4, 1050, 1150),
        ];
        let refs2 = vec![
            refs1[3].clone(),
            refs1[1].clone(),
            refs1[2].clone(),
            refs1[0].clone(),
        ];
        assert_eq!(verify_overlaps_fail(&refs1), verify_overlaps_fail(&refs2));
    }

    // same_shard_overlapping_blocks_flagged
    {
        let r1 = with_shard(block_ref_span(1, 0, 100), "1_of_4");
        let r2 = with_shard(block_ref_span(2, 50, 150), "1_of_4");
        let (failures, err) = verify_overlaps(&[r2.clone(), r1.clone()]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(failures.len(), 2);
        assert_eq!(
            failure_ulids(&failures),
            vec![r1.meta.ulid.clone(), r2.meta.ulid.clone()]
        );
        for f in &failures {
            assert_eq!(f.check, "overlapping-block");
            assert_eq!(f.shard, "1_of_4");
            assert!(f.err.contains("block in shard 1_of_4"));
            assert!(f
                .err
                .contains("overlaps 1 other block(s) in region [0, 150)"));
        }
    }

    // different_shards_overlapping_blocks_pass
    verify_overlaps_pass(&[
        with_shard(block_ref_span(1, 0, 100), "1_of_4"),
        with_shard(block_ref_span(2, 50, 150), "2_of_4"),
    ]);
    verify_overlaps_pass(&[
        with_shard(block_ref_span(1, 0, 100), "1_of_4"),
        with_shard(block_ref_span(2, 0, 100), "2_of_4"),
    ]);

    // unsharded_and_sharded_overlapping_blocks_flagged
    {
        let (failures, err) = verify_overlaps(&[
            with_shard(block_ref_span(2, 50, 150), "1_of_4"),
            block_ref_span(1, 0, 100),
        ]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(failure_shards(&failures), vec!["", "1_of_4"]);
        assert_eq!(failure_messages(&failures), vec![
            "unsharded block [minTime=0, maxTime=100) is in overlap region [0, 150), which mixes unsharded and sharded blocks",
            "block in shard 1_of_4 [minTime=50, maxTime=150) is in overlap region [0, 150), which mixes unsharded and sharded blocks",
        ]);
    }

    // mixed_shard_counts_overlapping_flagged
    {
        let (failures, err) = verify_overlaps(&[
            with_shard(block_ref_span(1, 0, 100), "1_of_4"),
            with_shard(block_ref_span(2, 0, 100), "1_of_2"),
        ]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(failure_shards(&failures), vec!["1_of_2", "1_of_4"]);
        for msg in failure_messages(&failures) {
            assert!(msg.contains("is in overlap region [0, 100), which mixes 2 different shard counts between 2 and 4"));
        }
    }

    // mixed_sharding_in_transitive_run_flags_every_block
    {
        let (failures, err) = verify_overlaps(&[
            with_shard(block_ref_span(3, 12, 20), "2_of_2"),
            block_ref_span(1, 0, 10),
            with_shard(block_ref_span(2, 5, 15), "1_of_2"),
        ]);
        assert_eq!(
            err.unwrap(),
            "3 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(failures.len(), 3);
        for msg in failure_messages(&failures) {
            assert!(msg.contains(
                "is in overlap region [0, 20), which mixes unsharded and sharded blocks"
            ));
        }

        let (failures, err) = verify_overlaps(&[
            with_shard(block_ref_span(3, 12, 20), "1_of_4"),
            with_shard(block_ref_span(1, 0, 10), "1_of_2"),
            with_shard(block_ref_span(2, 5, 15), "2_of_2"),
        ]);
        assert_eq!(
            err.unwrap(),
            "3 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(failures.len(), 3);
        for msg in failure_messages(&failures) {
            assert!(msg.contains("is in overlap region [0, 20), which mixes 2 different shard counts between 2 and 4"));
        }
    }

    // same_count_repeated_shard_in_shared_region_flagged
    {
        let r1 = with_shard(block_ref_span(1, 0, 100), "1_of_2");
        let r2 = with_shard(block_ref_span(2, 50, 150), "1_of_2");
        let r3 = with_shard(block_ref_span(3, 0, 150), "2_of_2");
        let (failures, err) = verify_overlaps(&[r3, r2.clone(), r1.clone()]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(
            failure_ulids(&failures),
            vec![r1.meta.ulid.clone(), r2.meta.ulid.clone()]
        );
        for msg in failure_messages(&failures) {
            assert!(msg.contains("block in shard 1_of_2"));
            assert!(msg.contains("overlaps 1 other block(s) in region [0, 150)"));
        }
    }

    // same_shard_blocks_in_one_region_that_do_not_overlap_pass
    verify_overlaps_pass(&[
        with_shard(block_ref_span(1, 0, 100), "1_of_2"),
        with_shard(block_ref_span(2, 50, 150), "2_of_2"),
        with_shard(block_ref_span(3, 120, 200), "1_of_2"),
    ]);

    // touching_unsharded_and_sharded_blocks_pass
    verify_overlaps_pass(&[
        block_ref_span(1, 0, 100),
        with_shard(block_ref_span(2, 100, 200), "1_of_2"),
    ]);

    // shard_ids_ordered_numerically
    {
        let (failures, err) = verify_overlaps(&[
            with_shard(block_ref_span(1, 0, 100), "10_of_16"),
            with_shard(block_ref_span(2, 50, 150), "10_of_16"),
            with_shard(block_ref_span(3, 0, 100), "2_of_16"),
            with_shard(block_ref_span(4, 50, 150), "2_of_16"),
        ]);
        assert_eq!(
            err.unwrap(),
            "4 block(s) overlap another block, across 2 region(s)"
        );
        assert_eq!(
            failure_shards(&failures),
            vec!["2_of_16", "2_of_16", "10_of_16", "10_of_16"]
        );
    }

    // does_not_reorder_input
    {
        let refs = vec![
            with_shard(block_ref_span(3, 12, 20), "2_of_2"),
            block_ref_span(1, 0, 10),
            with_shard(block_ref_span(2, 5, 15), "1_of_2"),
            with_shard(block_ref_span(4, 1000, 1100), "1_of_2"),
            with_shard(block_ref_span(5, 1050, 1150), "1_of_2"),
        ];
        let before = refs.clone();
        verify_overlaps_fail(&refs);
        assert_eq!(refs, before);
    }

    // mixed_region_messages_stay_bounded
    {
        let n = 1000u64;
        let stride = 6 * 60 * 60 * 1000i64;
        let mut refs = Vec::new();
        for i in 0..n {
            let min_t = i as i64 * stride;
            let mut block = block_ref_span(i, min_t, min_t + 2 * stride);
            if i % 2 == 1 {
                block = with_shard(block, "1_of_2");
            }
            refs.push(block);
        }
        let (failures, err) = verify_overlaps(&refs);
        assert_eq!(
            err.unwrap(),
            "1000 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(failures.len(), n as usize);
        for (i, msg) in failure_messages(&failures).iter().enumerate() {
            assert!(
                msg.len() < 200,
                "per-block message must not grow with batch size"
            );
            assert!(!msg.contains(&failures[i].block_ulid));
        }
    }

    // unsharded_overlap_uses_unsharded_message
    {
        let failures =
            verify_overlaps_fail(&[block_ref_span(1, 0, 100), block_ref_span(2, 50, 150)]);
        assert_eq!(failures.len(), 2);
        for f in &failures {
            assert!(f.shard.is_empty());
            assert!(f.err.contains("unsharded block [minTime="));
        }
    }

    // regions_counted_per_shard
    {
        let a1 = with_shard(block_ref_span(1, 0, 100), "1_of_2");
        let a2 = with_shard(block_ref_span(2, 50, 150), "1_of_2");
        let b1 = with_shard(block_ref_span(3, 0, 100), "2_of_2");
        let b2 = with_shard(block_ref_span(4, 50, 150), "2_of_2");
        let loner = block_ref_span(5, 500, 600);
        let (failures, err) = verify_overlaps(&[
            b2.clone(),
            loner.clone(),
            a2.clone(),
            b1.clone(),
            a1.clone(),
        ]);
        assert_eq!(
            err.unwrap(),
            "4 block(s) overlap another block, across 2 region(s)"
        );
        assert_eq!(
            failure_ulids(&failures),
            vec![
                a1.meta.ulid.clone(),
                a2.meta.ulid.clone(),
                b1.meta.ulid.clone(),
                b2.meta.ulid.clone(),
            ]
        );
        assert!(!failure_ulids(&failures).contains(&loner.meta.ulid));
    }

    // shards_ascending_within_a_region_regardless_of_input_order
    {
        let refs1 = vec![
            block_ref_span(1, 1000, 1100),
            block_ref_span(2, 1050, 1150),
            with_shard(block_ref_span(3, 0, 100), "2_of_2"),
            with_shard(block_ref_span(4, 50, 150), "2_of_2"),
            with_shard(block_ref_span(5, 0, 100), "1_of_2"),
            with_shard(block_ref_span(6, 50, 150), "1_of_2"),
        ];
        let refs2 = vec![
            refs1[5].clone(),
            refs1[2].clone(),
            refs1[1].clone(),
            refs1[4].clone(),
            refs1[3].clone(),
            refs1[0].clone(),
        ];
        let failures1 = verify_overlaps_fail(&refs1);
        let failures2 = verify_overlaps_fail(&refs2);
        assert_eq!(failures1, failures2);
        assert_eq!(
            failure_shards(&failures1),
            vec!["1_of_2", "1_of_2", "2_of_2", "2_of_2", "", ""]
        );
    }

    // empty_or_malformed_shard_label_groups_with_unsharded
    {
        for label in ["", "not-a-shard"] {
            let failures = verify_overlaps_fail(&[
                with_shard(block_ref_span(1, 0, 100), label),
                block_ref_span(2, 50, 150),
            ]);
            assert_eq!(failures.len(), 2, "label {label:?}");
            for f in &failures {
                assert!(f.shard.is_empty(), "label {label:?}");
            }
        }
        let (failures, err) = verify_overlaps(&[
            with_shard(block_ref_span(1, 0, 100), "not-a-shard"),
            with_shard(block_ref_span(2, 50, 150), "1_of_2"),
        ]);
        assert_eq!(
            err.unwrap(),
            "2 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(failure_shards(&failures), vec!["", "1_of_2"]);
        for msg in failure_messages(&failures) {
            assert!(msg.contains("which mixes unsharded and sharded blocks"));
        }
    }

    // every_message_stays_bounded_for_a_fully_overlapping_batch
    {
        let n = 1000u64;
        let stride = 6 * 60 * 60 * 1000i64;
        let mut refs = Vec::new();
        for i in 0..n {
            let min_t = i as i64 * stride;
            refs.push(block_ref_span(i, min_t, min_t + 2 * stride));
        }
        let (failures, err) = verify_overlaps(&refs);
        assert_eq!(
            err.unwrap(),
            "1000 block(s) overlap another block, across 1 region(s)"
        );
        assert_eq!(failures.len(), n as usize);
        for msg in failure_messages(&failures) {
            assert!(
                msg.len() < 150,
                "per-block message must not grow with batch size"
            );
        }
    }
}
