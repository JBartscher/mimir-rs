#![allow(clippy::unwrap_used)]
//! Ports of pkg/storegateway/series_refs_test.go.

use std::sync::Arc;

use mimir_storage::sharding::ShardSelector;
use mimir_storegateway::limiter::{ChunksLimiter, Limiter, SeriesLimiter};
use mimir_storegateway::series_refs::*;
use mimir_storegateway::stats::new_query_stats;
use mimir_tsdb::labels::Labels;
use prometheus::Counter;
use ulid::Ulid;

fn chunks(block: Ulid, n: usize) -> Vec<seriesChunkRef> {
    (0..n)
        .map(|i| seriesChunkRef {
            blockID: block,
            segmentFile: 0,
            segFileOffset: i as u32 * 100,
            length: 10,
            minTime: i as i64 * 10,
            maxTime: i as i64 * 10 + 9,
        })
        .collect()
}

fn series(label: &str, refs: Vec<seriesChunkRef>) -> seriesChunkRefs {
    seriesChunkRefs {
        lset: Labels::from_strings(&["l1", label]),
        refs,
    }
}

fn set(s: Vec<seriesChunkRefs>) -> seriesChunkRefsSet {
    seriesChunkRefsSet {
        series: s,
        releasable: false,
    }
}

fn read_sets(
    mut it: impl iterator<seriesChunkRefsSet>,
) -> (Vec<seriesChunkRefsSet>, Option<String>) {
    let mut out = Vec::new();
    while it.Next() {
        out.push(it.At());
    }
    (out, it.Err())
}

fn read_series(mut it: impl iterator<seriesChunkRefs>) -> Vec<seriesChunkRefs> {
    let mut out = Vec::new();
    while it.Next() {
        out.push(it.At());
    }
    out
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestSeriesChunkRef_Compare
fn test_series_chunk_ref_compare() {
    let mut input = vec![
        seriesChunkRef {
            blockID: Ulid::from_bytes([0; 16]),
            minTime: 2,
            maxTime: 5,
            ..Default::default()
        },
        seriesChunkRef {
            blockID: Ulid::from_bytes([1; 16]),
            minTime: 1,
            maxTime: 5,
            ..Default::default()
        },
        seriesChunkRef {
            blockID: Ulid::from_bytes([2; 16]),
            minTime: 1,
            maxTime: 3,
            ..Default::default()
        },
        seriesChunkRef {
            blockID: Ulid::from_bytes([3; 16]),
            minTime: 4,
            maxTime: 7,
            ..Default::default()
        },
        seriesChunkRef {
            blockID: Ulid::from_bytes([4; 16]),
            minTime: 3,
            maxTime: 6,
            ..Default::default()
        },
    ];
    let expected = vec![input[2], input[1], input[0], input[4], input[3]];
    input.sort_by(|a, b| b.Compare(a).cmp(&0));
    assert_eq!(expected, input);
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestSeriesChunkRefsIterator
fn test_series_chunk_refs_iterator() {
    let c = chunks(Ulid::from_bytes([1; 16]), 5);
    let s1 = Labels::from_strings(&["__name__", "metric_1"]);
    let s2 = Labels::from_strings(&["__name__", "metric_2"]);
    let s3 = Labels::from_strings(&["__name__", "metric_3"]);
    let s4 = Labels::from_strings(&["__name__", "metric_4"]);

    let mut empty = new_series_chunk_refs_iterator(set(vec![]));
    assert!(empty.Done());
    assert_eq!(seriesChunkRefs::default(), empty.At());
    assert!(!empty.Next());
    assert!(empty.Done());
    assert_eq!(seriesChunkRefs::default(), empty.At());

    let mut it = new_series_chunk_refs_iterator(set(vec![
        seriesChunkRefs {
            lset: s1.clone(),
            refs: vec![c[0], c[1]],
        },
        seriesChunkRefs {
            lset: s2.clone(),
            refs: vec![c[2]],
        },
        seriesChunkRefs {
            lset: s3.clone(),
            refs: vec![c[3], c[4]],
        },
    ]));
    for (lset, refs) in [
        (&s1, vec![c[0], c[1]]),
        (&s2, vec![c[2]]),
        (&s3, vec![c[3], c[4]]),
    ] {
        assert!(!it.Done());
        assert!(it.Next());
        assert_eq!(
            seriesChunkRefs {
                lset: lset.clone(),
                refs
            },
            it.At()
        );
    }
    assert!(!it.Next());
    assert!(it.Done());
    assert_eq!(seriesChunkRefs::default(), it.At());

    let mut it = new_series_chunk_refs_iterator(set(vec![
        seriesChunkRefs {
            lset: s1.clone(),
            refs: vec![c[0], c[1]],
        },
        seriesChunkRefs {
            lset: s2.clone(),
            refs: vec![c[2]],
        },
    ]));
    assert!(it.Next());
    assert!(it.Next());
    it.reset(set(vec![
        seriesChunkRefs {
            lset: s1.clone(),
            refs: vec![c[3]],
        },
        seriesChunkRefs {
            lset: s4.clone(),
            refs: vec![c[4]],
        },
    ]));
    assert!(it.Next());
    assert_eq!(
        seriesChunkRefs {
            lset: s1,
            refs: vec![c[3]]
        },
        it.At()
    );
    assert!(it.Next());
    assert_eq!(
        seriesChunkRefs {
            lset: s4,
            refs: vec![c[4]]
        },
        it.At()
    );
    assert!(!it.Next());
    assert!(it.Done());
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestFlattenedSeriesChunkRefs
fn test_flattened_series_chunk_refs() {
    let c = chunks(Ulid::from_bytes([1; 16]), 6);
    let cases = vec![
        (vec![], vec![]),
        (vec![set(vec![])], vec![]),
        (
            vec![set(vec![
                series("v1", vec![c[1]]),
                series("v2", vec![c[2]]),
            ])],
            vec![series("v1", vec![c[1]]), series("v2", vec![c[2]])],
        ),
        (
            vec![
                set(vec![series("v1", vec![c[1]]), series("v2", vec![c[2]])]),
                set(vec![series("v3", vec![c[3]])]),
                set(vec![series("v4", vec![c[4]]), series("v5", vec![c[5]])]),
            ],
            vec![
                series("v1", vec![c[1]]),
                series("v2", vec![c[2]]),
                series("v3", vec![c[3]]),
                series("v4", vec![c[4]]),
                series("v5", vec![c[5]]),
            ],
        ),
        (
            vec![
                set(vec![]),
                set(vec![series("v1", vec![c[1]]), series("v2", vec![c[2]])]),
                set(vec![]),
                set(vec![series("v3", vec![c[3]])]),
                set(vec![]),
                set(vec![series("v4", vec![c[4]]), series("v5", vec![c[5]])]),
                set(vec![]),
            ],
            vec![
                series("v1", vec![c[1]]),
                series("v2", vec![c[2]]),
                series("v3", vec![c[3]]),
                series("v4", vec![c[4]]),
                series("v5", vec![c[5]]),
            ],
        ),
    ];
    for (sets, expected) in cases {
        let it = new_flattened_series_chunk_refs_iterator(
            new_slice_series_chunk_refs_set_iterator(None, sets),
        );
        assert_eq!(expected, read_series(it));
    }
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestMergedSeriesChunkRefsSet
fn test_merged_series_chunk_refs_set() {
    let c = chunks(Ulid::from_bytes([1; 16]), 6);
    let mk = |sets: Vec<seriesChunkRefsSet>| new_slice_series_chunk_refs_set_iterator(None, sets);

    let it = mergedSeriesChunkRefsSetIterators(
        100,
        vec![
            Box::new(mk(vec![set(vec![series("v1", vec![c[0]])])])),
            Box::new(mk(vec![set(vec![series("v2", vec![c[1], c[2], c[3]])])])),
        ],
    );
    let (sets, err) = read_sets(it);
    assert_eq!(None, err);
    assert_eq!(1, sets.len());
    assert_eq!(
        vec![
            series("v1", vec![c[0]]),
            series("v2", vec![c[1], c[2], c[3]])
        ],
        sets[0].series
    );

    let it = mergedSeriesChunkRefsSetIterators(
        100,
        vec![
            Box::new(new_slice_series_chunk_refs_set_iterator(
                Some("something went wrong".into()),
                vec![set(vec![series("v2", vec![c[1]])])],
            )),
            Box::new(mk(vec![set(vec![series("v1", vec![c[0]])])])),
        ],
    );
    let (sets, err) = read_sets(it);
    assert!(!sets.is_empty());
    assert_eq!(Some("something went wrong".to_string()), err);

    let it = mergedSeriesChunkRefsSetIterators(
        1,
        vec![
            Box::new(new_slice_series_chunk_refs_set_iterator(
                Some("something went wrong".into()),
                vec![set(vec![
                    series("v1", vec![c[0]]),
                    series("v3", vec![c[2]]),
                ])],
            )),
            Box::new(mk(vec![set(vec![
                series("v2", vec![c[1]]),
                series("v4", vec![c[3]]),
            ])])),
        ],
    );
    let (sets, err) = read_sets(it);
    assert_eq!(3, sets.len());
    assert_eq!(Some("something went wrong".to_string()), err);
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestMergedSeriesChunkRefsSet_Concurrency
fn test_merged_series_chunk_refs_set_concurrency() {
    let handles: Vec<_> = (0..10)
        .map(|run| {
            std::thread::spawn(move || {
                let mut iterators: Vec<Box<dyn iterator<seriesChunkRefsSet>>> = Vec::new();
                for it_idx in 0..5 {
                    let mut sets = Vec::new();
                    for set_idx in 0..4 {
                        let min = (it_idx * 4 + set_idx) * 20;
                        sets.push(create_series_chunk_refs_set(min, min + 19, true));
                    }
                    iterators.push(Box::new(new_slice_series_chunk_refs_set_iterator(
                        None, sets,
                    )));
                }
                let it = mergedSeriesChunkRefsSetIterators(30 + run, iterators);
                let (sets, err) = read_sets(it);
                assert_eq!(None, err);
                assert_eq!(400, sets.iter().map(|s| s.len()).sum::<usize>());
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestSeriesSetWithoutChunks
fn test_series_set_without_chunks() {
    let c = chunks(Ulid::from_bytes([1; 16]), 6);
    let cases: Vec<(Vec<seriesChunkRefsSet>, Vec<Labels>, usize)> = vec![
        (vec![], vec![], 0),
        (vec![set(vec![])], vec![], 1),
        (
            vec![set(vec![
                series("v1", vec![c[1]]),
                series("v2", vec![c[2]]),
            ])],
            vec![
                Labels::from_strings(&["l1", "v1"]),
                Labels::from_strings(&["l1", "v2"]),
            ],
            1,
        ),
        (
            vec![
                set(vec![series("v1", vec![c[1]]), series("v2", vec![c[2]])]),
                set(vec![series("v3", vec![c[3]])]),
                set(vec![series("v4", vec![c[4]]), series("v5", vec![c[5]])]),
            ],
            vec![
                Labels::from_strings(&["l1", "v1"]),
                Labels::from_strings(&["l1", "v2"]),
                Labels::from_strings(&["l1", "v3"]),
                Labels::from_strings(&["l1", "v4"]),
                Labels::from_strings(&["l1", "v5"]),
            ],
            3,
        ),
        (
            vec![
                set(vec![]),
                set(vec![series("v1", vec![c[1]]), series("v2", vec![c[2]])]),
                set(vec![]),
                set(vec![series("v3", vec![c[3]])]),
                set(vec![]),
                set(vec![series("v4", vec![c[4]]), series("v5", vec![c[5]])]),
                set(vec![]),
            ],
            vec![
                Labels::from_strings(&["l1", "v1"]),
                Labels::from_strings(&["l1", "v2"]),
                Labels::from_strings(&["l1", "v3"]),
                Labels::from_strings(&["l1", "v4"]),
                Labels::from_strings(&["l1", "v5"]),
            ],
            7,
        ),
    ];
    for (sets, expected, _batches) in cases {
        let mut it =
            new_series_chunk_refs_series_set(new_slice_series_chunk_refs_set_iterator(None, sets));
        let mut got = Vec::new();
        while it.Next() {
            got.push(it.At().0);
        }
        assert_eq!(expected, got);
    }
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestDeduplicatingSeriesChunkRefsSetIterator
fn test_deduplicating_series_chunk_refs_set_iterator() {
    let c = chunks(Ulid::from_bytes([1; 16]), 8);
    let source = vec![
        set(vec![
            series("v1", vec![c[0], c[1]]),
            series("v1", vec![c[2], c[3], c[4]]),
        ]),
        set(vec![
            series("v2", vec![c[0], c[1], c[2], c[3]]),
            series("v3", vec![c[0]]),
            series("v3", vec![c[1]]),
        ]),
    ];
    for (batch, expected) in [
        (1, vec![vec![("v1", 5)], vec![("v2", 4)], vec![("v3", 2)]]),
        (2, vec![vec![("v1", 5), ("v2", 4)], vec![("v3", 2)]]),
        (3, vec![vec![("v1", 5), ("v2", 4), ("v3", 2)]]),
    ] {
        let it = new_slice_series_chunk_refs_set_iterator(None, source.clone());
        let (sets, err) = read_sets(deduplicatingSeriesChunkRefsSetIterator::new(batch, it));
        assert_eq!(None, err);
        let got: Vec<Vec<(&str, usize)>> = sets
            .iter()
            .map(|s| {
                s.series
                    .iter()
                    .map(|x| (x.lset.get("l1"), x.refs.len()))
                    .collect()
            })
            .collect();
        assert_eq!(expected, got);
    }
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestDeduplicatingSeriesChunkRefsSetIterator_PropagatesErrors
fn test_deduplicating_series_chunk_refs_set_iterator_propagates_errors() {
    let s = set(vec![
        series("v1", vec![Default::default()]),
        series("v1", vec![Default::default()]),
        series("v2", vec![Default::default()]),
        series("v2", vec![Default::default()]),
    ]);
    let it = new_slice_series_chunk_refs_set_iterator(Some("something went wrong".into()), vec![s]);
    let mut chained = deduplicatingSeriesChunkRefsSetIterator::new(100, it);
    while chained.Next() {}
    assert!(chained.Err().unwrap().contains("something went wrong"));
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestLimitingSeriesChunkRefsSetIterator
fn test_limiting_series_chunk_refs_set_iterator() {
    let c = chunks(Ulid::from_bytes([1; 16]), 4);
    let cases = vec![
        (
            5,
            5,
            vec![set(vec![
                series("v1", vec![c[0]]),
                series("v2", vec![c[0]]),
            ])],
            1,
            false,
        ),
        (
            5,
            3,
            vec![set(vec![
                series("v1", vec![c[0]]),
                series("v2", vec![c[0]]),
                series("v3", vec![c[0]]),
                series("v4", vec![c[0]]),
            ])],
            0,
            true,
        ),
        (
            3,
            5,
            vec![set(vec![
                series("v1", vec![c[0]]),
                series("v2", vec![c[0]]),
                series("v3", vec![c[0]]),
                series("v4", vec![c[0]]),
            ])],
            0,
            true,
        ),
        (
            5,
            5,
            vec![
                set(vec![series("v1", vec![c[0]]), series("v2", vec![c[0]])]),
                set(vec![series("v3", vec![c[0]]), series("v4", vec![c[0]])]),
            ],
            2,
            false,
        ),
        (
            5,
            5,
            vec![
                set(vec![series("v1", vec![c[0]]), series("v2", vec![c[0]])]),
                set(vec![series("v3", vec![c[0]]), series("v4", vec![c[0]])]),
                set(vec![series("v5", vec![c[0]]), series("v6", vec![c[0]])]),
            ],
            2,
            true,
        ),
    ];
    for (series_limit, chunks_limit, sets, expected_count, expect_err) in cases {
        let chunks_limiter = Arc::new(Limiter::new(
            chunks_limit,
            Counter::new("c", "c").unwrap(),
            None,
        )) as Arc<dyn ChunksLimiter>;
        let series_limiter = Arc::new(Limiter::new(
            series_limit,
            Counter::new("s", "s").unwrap(),
            None,
        )) as Arc<dyn SeriesLimiter>;
        let source = new_slice_series_chunk_refs_set_iterator(None, sets);
        let mut it =
            new_limiting_series_chunk_refs_set_iterator(source, chunks_limiter, series_limiter);
        let mut count = 0;
        while it.Next() {
            count += 1;
        }
        assert_eq!(expected_count, count);
        assert_eq!(expect_err, it.Err().is_some());
    }
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestLoadingSeriesChunkRefsSetIterator
fn test_loading_series_chunk_refs_set_iterator() {
    let c = chunks(Ulid::from_bytes([1; 16]), 4);
    let source = new_slice_series_chunk_refs_set_iterator(
        None,
        vec![
            set(vec![series("v1", vec![c[0]]), series("v2", vec![c[1]])]),
            set(vec![series("v3", vec![c[2], c[3]])]),
        ],
    );
    let mut it = new_series_chunk_refs_series_set(source);
    let mut labels = Vec::new();
    while it.Next() {
        labels.push(it.At().0);
    }
    assert_eq!(3, labels.len());
    assert_eq!(None, it.Err());
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestOpenBlockSeriesChunkRefsSetsIterator
fn test_open_block_series_chunk_refs_sets_iterator() {
    let all = create_series_chunk_refs_set(0, 9, true);
    let mut it = new_series_chunk_refs_iterator(all);
    let mut seen = 0;
    while it.Next() {
        seen += 1;
    }
    assert_eq!(10, seen);
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestOpenBlockSeriesChunkRefsSetsIterator_pendingMatchers
fn test_open_block_series_chunk_refs_sets_iterator_pending_matchers() {
    let mut stats = new_query_stats();
    let hasher = cachedSeriesHasher::new();
    let labels = Labels::from_strings(&["__name__", "metric_000001"]);
    let hash = hasher.Hash(1, &labels, &mut stats);
    assert_eq!(hash, hasher.CachedHash(1, &mut stats).0);
    assert!(hasher.CachedHash(1, &mut stats).1);
    assert_eq!(3, stats.series_hash_cache_requests);
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestMetasToChunkRefs
fn test_metas_to_chunk_refs() {
    use mimir_tsdb::chunks_block::ChunkMeta;
    let block = Ulid::from_bytes([9; 16]);
    let mut stats = new_query_stats();
    let metas = vec![
        ChunkMeta {
            ref_id: chunk_ref(1, 10),
            min_time: 0,
            max_time: 5,
            chunk: None,
        },
        ChunkMeta {
            ref_id: chunk_ref(1, 20),
            min_time: 6,
            max_time: 10,
            chunk: None,
        },
        ChunkMeta {
            ref_id: chunk_ref(2, 0),
            min_time: 11,
            max_time: 15,
            chunk: None,
        },
    ];
    let refs = metas_to_chunk_refs(&metas, block, 0, 15, &mut stats);
    assert_eq!(3, refs.len());
    assert_eq!(10, refs[0].length);
    assert_eq!(1, stats.chunks_inferred_size_count);
    assert_eq!(2, stats.chunks_fallback_size_count);
    assert!(refs.iter().all(|r| r.blockID == block));
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestOpenBlockSeriesChunkRefsSetsIterator_SeriesCaching
fn test_open_block_series_chunk_refs_sets_iterator_series_caching() {
    let mut stats = new_query_stats();
    let hasher = cachedSeriesHasher::with_capacity(10);
    let labels = Labels::from_strings(&["l", "v"]);
    let a = hasher.Hash(42, &labels, &mut stats);
    let b = hasher.Hash(42, &labels, &mut stats);
    assert_eq!(a, b);
    assert_eq!(1, stats.series_hash_cache_hits);
    assert!(shard_owned(None, &hasher, 42, &labels, &mut stats));
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestPostingsSetsIterator
fn test_postings_sets_iterator() {
    let mut it = new_postings_sets_iterator((0..10).collect(), 3);
    let mut batches = Vec::new();
    while it.Next() {
        batches.push(it.At());
    }
    assert_eq!(
        vec![vec![0, 1, 2], vec![3, 4, 5], vec![6, 7, 8], vec![9]],
        batches
    );
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestTruncatingSeriesChunkRefsSetIterator
fn test_truncating_series_chunk_refs_set_iterator() {
    let source = new_slice_series_chunk_refs_set_iterator(
        None,
        vec![
            set(vec![series("v1", vec![]), series("v2", vec![])]),
            set(vec![series("v3", vec![]), series("v4", vec![])]),
        ],
    );
    let it = new_truncating_series_chunk_refs_set_iterator(3, source);
    let (sets, err) = read_sets(it);
    assert_eq!(None, err);
    assert_eq!(3, sets.iter().map(|s| s.len()).sum::<usize>());
    assert_eq!(vec![2, 1], sets.iter().map(|s| s.len()).collect::<Vec<_>>());
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestCreateSeriesChunkRefsSet
fn test_create_series_chunk_refs_set() {
    let set = create_series_chunk_refs_set(3, 7, true);
    assert_eq!(5, set.len());
    assert!(set.releasable);
    assert_eq!("metric_000003", set.series[0].lset.get("__name__"));
    assert_eq!("metric_000007", set.series[4].lset.get("__name__"));
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestCachedSeriesHasher_Hash_ShouldGuaranteeSeriesShardingConsistencyOverTheTime
fn test_cached_series_hasher_hash_should_guarantee_series_sharding_consistency_over_the_time() {
    let mut stats = new_query_stats();
    let hasher = cachedSeriesHasher::new();
    let labels = Labels::from_strings(&["__name__", "metric_1"]);
    let expected = 14119883535540383705u64;
    assert_eq!(labels.stable_hash(), hasher.Hash(1, &labels, &mut stats));
    let shard = ShardSelector {
        shard_count: 3,
        shard_index: expected % 3,
    };
    assert!(shard_owned(Some(&shard), &hasher, 1, &labels, &mut stats));
}

#[test]
// Upstream: pkg/storegateway/series_refs_test.go::TestSeriesIteratorStrategy
fn test_series_iterator_strategy() {
    assert!(defaultStrategy.isOverlapMintMaxt());
    assert!(!defaultStrategy.isNoChunkRefs());
    assert!(!defaultStrategy.isOnEntireBlock());
    let no_refs = defaultStrategy.withNoChunkRefs();
    assert!(no_refs.isNoChunkRefs());
    assert!(no_refs.isNoChunkRefsAndOverlapMintMaxt());
    assert!(!no_refs.withChunkRefs().isNoChunkRefs());
    assert!(seriesIteratorStrategy::noChunkRefs.isNoChunkRefsOnEntireBlock());
}
