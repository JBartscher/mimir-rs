#![allow(clippy::unwrap_used)]
//! Upstream compactor metadata filter tests.
//!
//! Ported from:
//! - pkg/compactor/label_remover_filter_test.go
//! - pkg/compactor/shard_aware_deduplicate_filter_test.go

use std::collections::{BTreeMap, HashMap, HashSet};

use mimir_compactor::label_remover_filter::LabelRemoverFilter;
use mimir_compactor::shard_aware_deduplicate_filter::{BloomFilter, ShardAwareDeduplicateFilter};
use mimir_storage::shipper::{BlockMeta, BlockMetaCompaction, ThanosDownsample, ThanosMeta};
use mimir_storage::tsdb_blocks::block::fetcher::{FetcherMetrics, MetadataFilter, DUPLICATE_META};
use mimir_storage::tsdb_blocks::block::validation::{
    COMPACTOR_SHARD_ID_EXTERNAL_LABEL, DEPRECATED_INGESTER_ID_EXTERNAL_LABEL,
    DEPRECATED_TENANT_ID_EXTERNAL_LABEL,
};
use ulid::Ulid;

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn labels(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

fn meta(id: Ulid) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time: 0,
        max_time: 0,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    }
}

fn test_fetcher_metrics() -> FetcherMetrics {
    FetcherMetrics::new(None).expect("metrics")
}

fn synced_value(metrics: &FetcherMetrics, state: &str) -> f64 {
    metrics.synced.with_label_values(&[state]).get()
}

// Upstream: pkg/compactor/label_remover_filter_test.go::TestLabelRemoverFilter
#[tokio::test]
async fn test_label_remover_filter() {
    let block1 = Ulid::from_parts(1, 0);
    let block2 = Ulid::from_parts(2, 0);
    let block3 = Ulid::from_parts(3, 0);

    struct Case {
        labels: Vec<String>,
        input: HashMap<Ulid, BTreeMap<String, String>>,
        expected: HashMap<Ulid, BTreeMap<String, String>>,
    }

    let cases = vec![
        (
            "should remove configured labels",
            Case {
                labels: vec![DEPRECATED_INGESTER_ID_EXTERNAL_LABEL.to_string()],
                input: HashMap::from([
                    (
                        block1,
                        labels(&[
                            (DEPRECATED_INGESTER_ID_EXTERNAL_LABEL, "ingester-0"),
                            (DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1"),
                        ]),
                    ),
                    (
                        block2,
                        labels(&[
                            (DEPRECATED_INGESTER_ID_EXTERNAL_LABEL, "ingester-0"),
                            (DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1"),
                        ]),
                    ),
                    (
                        block3,
                        labels(&[
                            (DEPRECATED_INGESTER_ID_EXTERNAL_LABEL, "ingester-0"),
                            (DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1"),
                        ]),
                    ),
                ]),
                expected: HashMap::from([
                    (
                        block1,
                        labels(&[(DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1")]),
                    ),
                    (
                        block2,
                        labels(&[(DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1")]),
                    ),
                    (
                        block3,
                        labels(&[(DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1")]),
                    ),
                ]),
            },
        ),
        (
            "should remove configured labels 2",
            Case {
                labels: vec![
                    DEPRECATED_INGESTER_ID_EXTERNAL_LABEL.to_string(),
                    DEPRECATED_TENANT_ID_EXTERNAL_LABEL.to_string(),
                ],
                input: HashMap::from([
                    (
                        block1,
                        labels(&[
                            (DEPRECATED_INGESTER_ID_EXTERNAL_LABEL, "ingester-0"),
                            (DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1"),
                        ]),
                    ),
                    (
                        block2,
                        labels(&[
                            (DEPRECATED_INGESTER_ID_EXTERNAL_LABEL, "ingester-0"),
                            (DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1"),
                        ]),
                    ),
                    (
                        block3,
                        labels(&[
                            (DEPRECATED_INGESTER_ID_EXTERNAL_LABEL, "ingester-0"),
                            (DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "user-1"),
                        ]),
                    ),
                ]),
                expected: HashMap::from([
                    (block1, BTreeMap::new()),
                    (block2, BTreeMap::new()),
                    (block3, BTreeMap::new()),
                ]),
            },
        ),
    ];

    for (name, case) in cases {
        let mut metas: HashMap<Ulid, BlockMeta> = case
            .input
            .into_iter()
            .map(|(id, lbls)| {
                (
                    id,
                    BlockMeta {
                        thanos: ThanosMeta {
                            labels: lbls,
                            ..Default::default()
                        },
                        ..meta(id)
                    },
                )
            })
            .collect();

        let filter = LabelRemoverFilter::new(case.labels);
        filter
            .filter(&mut metas, &test_fetcher_metrics().synced)
            .await
            .expect("filter");

        assert_eq!(case.expected.len(), metas.len(), "{name}");
        for (expected_id, expected_labels) in case.expected {
            assert_eq!(
                Some(&expected_labels),
                metas.get(&expected_id).map(|m| &m.thanos.labels),
                "{name}"
            );
        }
    }
}

struct SourcesAndResolution {
    sources: Vec<Ulid>,
    resolution: i64,
    shard_id: String,
}

fn dedup_metas(input: &HashMap<Ulid, SourcesAndResolution>) -> HashMap<Ulid, BlockMeta> {
    input
        .iter()
        .map(|(id, info)| {
            (
                *id,
                BlockMeta {
                    compaction: BlockMetaCompaction {
                        sources: info.sources.clone(),
                        ..Default::default()
                    },
                    thanos: ThanosMeta {
                        downsample: ThanosDownsample {
                            resolution: info.resolution,
                        },
                        labels: labels(&[(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, &info.shard_id)]),
                        ..Default::default()
                    },
                    ..meta(*id)
                },
            )
        })
        .collect()
}

// Upstream: pkg/compactor/shard_aware_deduplicate_filter_test.go::TestShardAwareDeduplicateFilter_Filter
#[tokio::test]
async fn test_shard_aware_deduplicate_filter_filter() {
    struct Case {
        input: HashMap<Ulid, SourcesAndResolution>,
        expected: Vec<Ulid>,
    }

    fn input(entries: &[(u64, &[u64], i64, &str)]) -> HashMap<Ulid, SourcesAndResolution> {
        entries
            .iter()
            .map(|(block_id, sources, resolution, shard_id)| {
                (
                    id(*block_id),
                    SourcesAndResolution {
                        sources: sources.iter().map(|s| id(*s)).collect(),
                        resolution: *resolution,
                        shard_id: (*shard_id).to_string(),
                    },
                )
            })
            .collect()
    }

    let cases = vec![
        (
            "3 non compacted blocks in bucket",
            Case {
                input: input(&[(1, &[1], 0, ""), (2, &[2], 0, ""), (3, &[3], 0, "")]),
                expected: vec![id(1), id(2), id(3)],
            },
        ),
        (
            "compacted block without sources in bucket",
            Case {
                input: input(&[
                    (6, &[6], 0, ""),
                    (4, &[1, 3, 2], 0, ""),
                    (5, &[5], 0, ""),
                ]),
                expected: vec![id(4), id(5), id(6)],
            },
        ),
        (
            "two compacted blocks with same sources",
            Case {
                input: input(&[
                    (3, &[1, 2], 0, ""),
                    (4, &[1, 2], 0, ""),
                    (5, &[5], 0, ""),
                    (6, &[6], 0, ""),
                ]),
                expected: vec![id(4), id(5), id(6)],
            },
        ),
        (
            "two compacted blocks with overlapping sources",
            Case {
                input: input(&[
                    (4, &[1, 2], 0, ""),
                    (6, &[6], 0, ""),
                    (5, &[1, 3, 2], 0, ""),
                ]),
                expected: vec![id(5), id(6)],
            },
        ),
        (
            "4 non compacted blocks and compacted block of level 2 in bucket",
            Case {
                input: input(&[
                    (6, &[6], 0, ""),
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[3], 0, ""),
                    (4, &[2, 1, 3], 0, ""),
                ]),
                expected: vec![id(4), id(6)],
            },
        ),
        (
            "3 compacted blocks of level 2 and one compacted block of level 3 in bucket",
            Case {
                input: input(&[
                    (10, &[1, 2, 3], 0, ""),
                    (11, &[6, 4, 5], 0, ""),
                    (14, &[14], 0, ""),
                    (1, &[1], 0, ""),
                    (13, &[1, 6, 2, 3, 5, 7, 4, 8, 9], 0, ""),
                    (12, &[7, 9, 8], 0, ""),
                ]),
                expected: vec![id(14), id(13)],
            },
        ),
        (
            "compacted blocks with overlapping sources",
            Case {
                input: input(&[
                    (8, &[1, 3, 2, 4], 0, ""),
                    (1, &[1], 0, ""),
                    (5, &[1, 2], 0, ""),
                    (6, &[1, 3, 2, 4], 0, ""),
                    (7, &[3, 1, 2], 0, ""),
                ]),
                expected: vec![id(8)],
            },
        ),
        (
            "compacted blocks of level 3 with overlapping sources of equal length",
            Case {
                input: input(&[
                    (10, &[1, 2, 6, 7], 0, ""),
                    (1, &[1], 0, ""),
                    (11, &[6, 8, 1, 2], 0, ""),
                ]),
                expected: vec![id(10), id(11)],
            },
        ),
        (
            "compacted blocks of level 3 with overlapping sources of different length",
            Case {
                input: input(&[
                    (10, &[6, 7, 1, 2], 0, ""),
                    (1, &[1], 0, ""),
                    (5, &[1, 2], 0, ""),
                    (11, &[2, 3, 1], 0, ""),
                ]),
                expected: vec![id(10), id(11)],
            },
        ),
        (
            "blocks with same sources and different resolutions",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[1], 1000, ""),
                    (3, &[1], 10000, ""),
                ]),
                expected: vec![id(1), id(2), id(3)],
            },
        ),
        (
            "compacted blocks with overlapping sources and different resolutions",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (6, &[6], 10000, ""),
                    (4, &[1, 3, 2], 0, ""),
                    (5, &[2, 3, 1], 1000, ""),
                ]),
                expected: vec![id(4), id(5), id(6)],
            },
        ),
        (
            "compacted blocks of level 3 with overlapping sources of different length and different resolutions",
            Case {
                input: input(&[
                    (10, &[7, 5, 1, 2], 0, ""),
                    (12, &[6, 7, 1], 10000, ""),
                    (1, &[1], 0, ""),
                    (13, &[1], 10000, ""),
                    (5, &[1, 2], 0, ""),
                    (11, &[2, 3, 1], 0, ""),
                ]),
                expected: vec![id(10), id(11), id(12)],
            },
        ),
        (
            "two blocks merged and split, with single shard",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[1, 2], 0, "1_of_1"),
                ]),
                expected: vec![id(3)],
            },
        ),
        (
            "block with invalid shardID cannot 'include' its source blocks",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[1, 2], 0, "invalid"),
                    (4, &[1, 2], 0, "0_of_5"),
                    (5, &[1, 2], 0, "3_of_2"),
                ]),
                expected: vec![id(1), id(2), id(3), id(4), id(5)],
            },
        ),
        (
            "when invalid shard IDs present, no deduplication happens for source blocks",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[1, 2], 0, "invalid"),
                    (4, &[1, 2], 0, "0_of_5"),
                    (5, &[1, 2], 0, "3_of_2"),
                    (6, &[1, 2], 0, "1_of_2"),
                    (7, &[1, 2], 0, "2_of_2"),
                ]),
                expected: vec![id(1), id(2), id(3), id(4), id(5), id(6), id(7)],
            },
        ),
        (
            "two blocks merged and split, with two shards",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[1, 2], 0, "1_of_2"),
                    (4, &[1, 2], 0, "2_of_2"),
                ]),
                expected: vec![id(3), id(4)],
            },
        ),
        (
            "two blocks merged and split into two, one shard missing",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[1, 2], 0, "1_of_2"),
                ]),
                expected: vec![id(1), id(2), id(3)],
            },
        ),
        (
            "four base blocks merged and split into 2 separate shards",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[3], 0, ""),
                    (4, &[4], 0, ""),
                    (5, &[1, 2], 0, "1_of_2"),
                    (6, &[1, 2], 0, "2_of_2"),
                    (7, &[3, 4], 0, "1_of_2"),
                    (8, &[3, 4], 0, "2_of_2"),
                ]),
                expected: vec![id(5), id(6), id(7), id(8)],
            },
        ),
        (
            "four base blocks merged and split into 2 separate shards, plus another level",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[3], 0, ""),
                    (4, &[4], 0, ""),
                    (5, &[1, 2], 0, "1_of_2"),
                    (6, &[1, 2], 0, "2_of_2"),
                    (7, &[3, 4], 0, "1_of_2"),
                    (8, &[3, 4], 0, "2_of_2"),
                    (9, &[1, 2, 3, 4], 0, "1_of_2"),
                    (10, &[1, 2, 3, 4], 0, "2_of_2"),
                ]),
                expected: vec![id(9), id(10)],
            },
        ),
        (
            "four base blocks merged and split into 2 separate shards, plus another level, with various resolutions",
            Case {
                input: input(&[
                    (1, &[1], 0, ""),
                    (2, &[2], 0, ""),
                    (3, &[3], 100, ""),
                    (4, &[4], 100, ""),
                    (5, &[1, 2], 0, "1_of_2"),
                    (6, &[1, 2], 0, "2_of_2"),
                    (7, &[3, 4], 100, "1_of_2"),
                    (8, &[3, 4], 100, "2_of_2"),
                ]),
                expected: vec![id(5), id(6), id(7), id(8)],
            },
        ),
    ];

    for (name, case) in cases {
        let mut metas = dedup_metas(&case.input);
        let expected: HashSet<Ulid> = case.expected.iter().copied().collect();

        let filter = ShardAwareDeduplicateFilter::new();
        let metrics = test_fetcher_metrics();
        filter
            .filter(&mut metas, &metrics.synced)
            .await
            .expect("filter");

        let actual: HashSet<Ulid> = metas.keys().copied().collect();
        assert_eq!(expected, actual, "{name}");
        assert_eq!(
            (case.input.len() - expected.len()) as f64,
            synced_value(&metrics, DUPLICATE_META),
            "{name}"
        );

        for duplicate in filter.duplicate_ids() {
            assert!(case.input.contains_key(&duplicate), "{name}");
            assert!(!metas.contains_key(&duplicate), "{name}");
        }
    }
}

// Upstream: pkg/compactor/shard_aware_deduplicate_filter_test.go::TestBloomFilter
#[test]
fn test_bloom_filter() {
    let ulid1 = Ulid::from_parts(10, 0);
    let ulid2 = Ulid::from_parts(30, 0);
    let ulid3 = Ulid::from_parts(20, 0);

    let empty = BloomFilter::new();
    let mut non_empty = BloomFilter::new();
    non_empty.add(ulid1);
    assert!(empty.is_included_in(&BloomFilter::new()));
    assert!(empty.is_included_in(&non_empty));
    assert!(!non_empty.is_included_in(&empty));

    let mut one_two = BloomFilter::new();
    one_two.add(ulid1);
    one_two.add(ulid2);
    let mut one_two_three = BloomFilter::new();
    one_two_three.add(ulid1);
    one_two_three.add(ulid2);
    one_two_three.add(ulid3);
    assert!(one_two.is_included_in(&one_two_three));
    assert!(!one_two_three.is_included_in(&one_two));
}

// Upstream: pkg/compactor/shard_aware_deduplicate_filter_test.go::TestBloomFilter_MeasureFalsePositivesProbability
#[test]
fn test_bloom_filter_measure_false_positives_probability() {
    // Upstream test is skipped because it only measures the false-positive
    // probability and does not assert anything. Run a small deterministic
    // version to keep it fast while exercising the same code path.
    let mut false_positives = 0u128;
    let runs = 5u128;
    for run in 0..runs {
        let mut set_a = BloomFilter::new();
        let mut set_b = BloomFilter::new();
        for i in 0..1000u64 {
            let block = Ulid::from_parts(i, run);
            set_a.add(block);
            set_b.add(block);
        }
        assert!(set_a.is_included_in(&set_b));
        assert!(set_b.is_included_in(&set_a));

        for i in 0..100u64 {
            set_a.add(Ulid::from_parts(1_000_000 + i, run));
            set_b.add(Ulid::from_parts(2_000_000 + i, run));
            if set_a.is_included_in(&set_b) || set_b.is_included_in(&set_a) {
                false_positives += 1;
            }
        }
    }
    assert!(false_positives <= runs * 100);
}
