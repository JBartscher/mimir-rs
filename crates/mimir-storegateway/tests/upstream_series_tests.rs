#![allow(clippy::unwrap_used)]
#![allow(clippy::vec_init_then_push)]
#![allow(clippy::needless_range_loop)]
//! Ports of pkg/storegateway/series_chunks_test.go and series_refs_streaming_test.go.

#![allow(non_snake_case, non_camel_case_types)]

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use mimir_common::services::ServiceContext;
use mimir_proto::storepb::{AggrChunk, Chunk};
use mimir_storegateway::series_chunks::*;
use mimir_storegateway::series_refs::*;
use mimir_storegateway::series_refs_streaming::*;
use mimir_storegateway::stats::SafeQueryStats;
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

static POOL_TEST_LOCK: Mutex<()> = Mutex::new(());

fn labels(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

fn metric(name: &str) -> Labels {
    labels(&[("__name__", name)])
}

fn read_all<Set, I: iterator<Set>>(it: &mut I) -> Vec<Set> {
    let mut out = Vec::new();
    while it.Next() {
        out.push(it.At());
    }
    out
}

fn lcg(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *seed
}

#[test]
// Upstream: pkg/storegateway/series_chunks_test.go::TestSeriesChunksSet
fn test_series_chunks_set() {
    let _guard = POOL_TEST_LOCK.lock().unwrap();

    let mut seed = 7u64;
    for _ in 0..1000 {
        let capacity = 10 + (lcg(&mut seed) % 990) as usize;
        let mut set = newSeriesChunksSet(capacity, true);
        assert!(set.series.capacity() >= capacity);
        set.release();
    }

    seriesChunksSlicePool().reset();
    for _ in 0..1000 {
        let mut set = newSeriesChunksSet(10, true);
        let lset = metric("metric");
        set.series.resize(10, seriesChunks::default());
        for i in 0..10 {
            assert_eq!(seriesChunks::default(), set.series[i]);
            set.series[i].lset = lset.clone();
            set.series[i].chks = set.newSeriesAggrChunkSlice(10);
        }
        for i in 0..10 {
            set.series[i].chks = set.newSeriesAggrChunkSlice(10);
            for j in 0..10 {
                assert_eq!(AggrChunk::default(), set.series[i].chks[j]);
                set.series[i].chks[j].min_time = 10;
                set.series[i].chks[j].max_time = 10;
                set.series[i].chks[j].raw = Chunk {
                    r#type: 0,
                    data: Bytes::from_static(&[1, 2, 3]),
                };
            }
        }
        set.release();
    }
    assert!(seriesChunksSlicePool().gets.load(Ordering::SeqCst) > 0);
    assert_eq!(0, seriesChunksSlicePool().balance.load(Ordering::SeqCst));

    chunksSlicePool().reset();
    let mut set = newSeriesChunksSet(1, true);
    let slice = set.newSeriesAggrChunkSlice(seriesChunksSlabSize - 1);
    assert_eq!(seriesChunksSlabSize - 1, slice.len());
    assert_eq!(seriesChunksSlabSize - 1, slice.capacity());
    assert_eq!(1, chunksSlicePool().gets.load(Ordering::SeqCst));
    let slice = set.newSeriesAggrChunkSlice(seriesChunksSlabSize);
    assert_eq!(seriesChunksSlabSize, slice.len());
    assert_eq!(seriesChunksSlabSize, slice.capacity());
    assert_eq!(2, chunksSlicePool().gets.load(Ordering::SeqCst));
    set.release();
    assert_eq!(0, chunksSlicePool().balance.load(Ordering::SeqCst));

    chunksSlicePool().reset();
    let mut set = newSeriesChunksSet(1, false);
    let slice = set.newSeriesAggrChunkSlice(seriesChunksSlabSize);
    assert_eq!(seriesChunksSlabSize, slice.len());
    assert_eq!(seriesChunksSlabSize, slice.capacity());
    assert_eq!(0, chunksSlicePool().gets.load(Ordering::SeqCst));
    assert_eq!(0, chunksSlicePool().balance.load(Ordering::SeqCst));
    set.release();
    assert_eq!(0, chunksSlicePool().gets.load(Ordering::SeqCst));
    assert_eq!(0, chunksSlicePool().balance.load(Ordering::SeqCst));
}

#[derive(Clone)]
struct SliceSeriesChunksSetIterator {
    current: i64,
    sets: Vec<seriesChunksSet>,
    err: Option<String>,
    err_at: usize,
}

impl SliceSeriesChunksSetIterator {
    fn new(sets: Vec<seriesChunksSet>) -> Self {
        Self {
            current: -1,
            sets,
            err: None,
            err_at: usize::MAX,
        }
    }

    fn with_error(err: &str, err_at: usize, sets: Vec<seriesChunksSet>) -> Self {
        Self {
            current: -1,
            sets,
            err: Some(err.to_string()),
            err_at,
        }
    }
}

impl iterator<seriesChunksSet> for SliceSeriesChunksSetIterator {
    fn Next(&mut self) -> bool {
        self.current += 1;
        if self.err.is_some() && self.current >= self.err_at as i64 {
            return false;
        }
        self.current < self.sets.len() as i64
    }

    fn At(&self) -> seriesChunksSet {
        self.sets
            .get(self.current as usize)
            .cloned()
            .unwrap_or_default()
    }

    fn Err(&self) -> Option<String> {
        if self.err.is_some() && self.current >= self.err_at as i64 {
            self.err.clone()
        } else {
            None
        }
    }
}

struct DelayedIterator<Set, I> {
    delay: Duration,
    wrapped: I,
    _marker: std::marker::PhantomData<Set>,
}

impl<Set, I: iterator<Set>> DelayedIterator<Set, I> {
    fn new(delay: Duration, wrapped: I) -> Self {
        Self {
            delay,
            wrapped,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<Set, I: iterator<Set>> iterator<Set> for DelayedIterator<Set, I> {
    fn Next(&mut self) -> bool {
        thread::sleep(self.delay);
        self.wrapped.Next()
    }

    fn At(&self) -> Set {
        thread::sleep(self.delay);
        self.wrapped.At()
    }

    fn Err(&self) -> Option<String> {
        self.wrapped.Err()
    }
}

fn preloading_sets() -> Vec<seriesChunksSet> {
    (0..10)
        .map(|i| {
            let mut set = newSeriesChunksSet(1, false);
            set.series.push(seriesChunks {
                lset: metric(&format!("metric_{i}")),
                chks: Vec::new(),
            });
            set
        })
        .collect()
}

#[test]
// Upstream: pkg/storegateway/series_chunks_test.go::TestPreloadingSetIterator
fn test_preloading_set_iterator() {
    let _guard = POOL_TEST_LOCK.lock().unwrap();
    let sets = preloading_sets();
    let delay = Duration::from_millis(10);

    for preload_size in 1..=sets.len() + 1 {
        let source = DelayedIterator::new(delay, SliceSeriesChunksSetIterator::new(sets.clone()));
        let mut preloading = preloadingSetIterator::new(
            ServiceContext::background(),
            preload_size,
            Box::new(source),
        );
        let mut idx = 0;
        while preloading.Next() {
            assert_eq!(None, preloading.Err(), "preload size {preload_size}");
            assert_eq!(sets[idx], preloading.At());
            idx += 1;
        }
        assert_eq!(None, preloading.Err());
        assert_eq!(sets.len(), idx);
    }

    for preload_size in 1..=sets.len() + 1 {
        let source = DelayedIterator::new(
            delay,
            SliceSeriesChunksSetIterator::with_error("mocked error", sets.len(), sets.clone()),
        );
        let mut preloading = preloadingSetIterator::new(
            ServiceContext::background(),
            preload_size,
            Box::new(source),
        );
        let mut idx = 0;
        while preloading.Next() {
            assert_eq!(None, preloading.Err());
            assert_eq!(sets[idx], preloading.At());
            idx += 1;
        }
        assert!(preloading.Err().is_some());
        assert_eq!(sets.len(), idx);
    }

    let ctx = ServiceContext::background();
    let source = DelayedIterator::new(
        delay,
        SliceSeriesChunksSetIterator::with_error("mocked error", sets.len(), sets.clone()),
    );
    let mut preloading = preloadingSetIterator::new(ctx.clone(), 1, Box::new(source));
    assert!(preloading.Next());
    assert_eq!(None, preloading.Err());
    assert_eq!(sets[0], preloading.At());
    ctx.cancel();
    thread::sleep(Duration::from_millis(100));
    assert!(!preloading.Next());
    assert_eq!(None, preloading.Err());

    let ctx = ServiceContext::background();
    let source = DelayedIterator::new(
        delay,
        SliceSeriesChunksSetIterator::with_error("mocked error", sets.len(), sets.clone()),
    );
    let mut preloading = preloadingSetIterator::new(ctx.clone(), 1, Box::new(source));
    assert!(preloading.Next());
    assert_eq!(None, preloading.Err());
    assert_eq!(sets[0], preloading.At());
    ctx.cancel();
}

#[test]
// Upstream: pkg/storegateway/series_chunks_test.go::TestPreloadingSetIterator_Concurrency
fn test_preloading_set_iterator_concurrency() {
    let _guard = POOL_TEST_LOCK.lock().unwrap();
    let sets: Vec<seriesChunksSet> = (0..100)
        .map(|i| {
            let mut set = newSeriesChunksSet(1, false);
            set.series.push(seriesChunks {
                lset: metric(&format!("metric_{i}")),
                chks: Vec::new(),
            });
            set
        })
        .collect();

    for _ in 0..100 {
        let source =
            SliceSeriesChunksSetIterator::with_error("mocked error", sets.len(), sets.clone());
        let mut preloading =
            preloadingSetIterator::new(ServiceContext::background(), 10, Box::new(source));
        while preloading.Next() {
            assert_eq!(None, preloading.Err());
            assert!(!preloading.At().series.is_empty());
        }
        assert!(preloading.Err().is_some());
    }
}

#[test]
// Upstream: pkg/storegateway/series_chunks_test.go::TestPreloadingSetIterator_ContextCancellation
fn test_preloading_set_iterator_context_cancellation() {
    let _guard = POOL_TEST_LOCK.lock().unwrap();
    let mut set = newSeriesChunksSet(1, false);
    set.series.push(seriesChunks {
        lset: metric("metric_0"),
        chks: Vec::new(),
    });
    let ctx = ServiceContext::background();
    let source = SliceSeriesChunksSetIterator::with_error("mocked error", 1, vec![set]);
    let mut preloading = preloadingSetIterator::new(ctx.clone(), 1, Box::new(source));
    assert!(preloading.Next());
    assert!(!preloading.At().series.is_empty());
    ctx.cancel();
}
#[derive(Clone)]
struct TestBlockSeries {
    lset: Labels,
    refs: Vec<u64>,
    chks: Vec<AggrChunk>,
}

struct TestBlock {
    ulid: Ulid,
    series: Vec<TestBlockSeries>,
}

impl TestBlock {
    fn series_chunks(&self, idx: usize) -> seriesChunks {
        seriesChunks {
            lset: self.series[idx].lset.clone(),
            chks: self.series[idx].chks.clone(),
        }
    }

    fn to_series_chunk_refs(&self, idx: usize) -> seriesChunkRefs {
        let series = &self.series[idx];
        let refs = series
            .chks
            .iter()
            .enumerate()
            .map(|(i, chunk)| seriesChunkRef {
                blockID: self.ulid,
                segFileOffset: chunk_offset(series.refs[i]),
                segmentFile: chunk_segment_file(series.refs[i]),
                minTime: chunk.min_time,
                maxTime: chunk.max_time,
                length: 0,
            })
            .collect();
        seriesChunkRefs {
            lset: series.lset.clone(),
            refs,
        }
    }
}

struct ChunkReaderMock {
    chunks: HashMap<u64, AggrChunk>,
    add_load_err: Option<String>,
    load_err: Option<String>,
    to_load: HashMap<u64, (usize, usize)>,
}

impl ChunkReaderMock {
    fn new(
        series: &[TestBlockSeries],
        add_load_err: Option<String>,
        load_err: Option<String>,
    ) -> Self {
        let mut chunks = HashMap::new();
        for s in series {
            for (i, chunk) in s.chks.iter().enumerate() {
                chunks.insert(s.refs[i], chunk.clone());
            }
        }
        Self {
            chunks,
            add_load_err,
            load_err,
            to_load: HashMap::new(),
        }
    }
}

impl ChunkReader for ChunkReaderMock {
    fn add_load(
        &mut self,
        id: u64,
        series_entry: usize,
        chunk_entry: usize,
        _length: u32,
    ) -> Result<(), String> {
        if let Some(err) = &self.add_load_err {
            return Err(err.clone());
        }
        self.to_load.insert(id, (series_entry, chunk_entry));
        Ok(())
    }

    fn load(
        &mut self,
        result: &mut [seriesChunks],
        chunks_pool: &mimir_common::pool::SafeSlabPool<u8>,
        _stats: &mimir_storegateway::stats::SafeQueryStats,
    ) -> Result<(), String> {
        if let Some(err) = &self.load_err {
            return Err(err.clone());
        }
        for (chunk_ref, (series_idx, chunk_idx)) in &self.to_load {
            let data = self.chunks[chunk_ref].raw.data.clone();
            let mut copied = chunks_pool.get(data.len()).to_vec();
            copied.copy_from_slice(&data);
            result[*series_idx].chks[*chunk_idx].raw = Chunk {
                r#type: 0,
                data: Bytes::from(copied),
            };
        }
        Ok(())
    }

    fn reset(&mut self) {
        self.to_load.clear();
    }
}

fn generate_series_entries(num_series: usize, offset: usize) -> Vec<TestBlockSeries> {
    (0..num_series)
        .map(|i| {
            let series_id = offset + i;
            let refs = (0..50)
                .map(|j| ((series_id * 50 + j) as u64) << 32 | (j as u64 * 8))
                .collect::<Vec<_>>();
            let chks = (0..50)
                .map(|j| AggrChunk {
                    min_time: (j * 10) as i64,
                    max_time: (j * 10 + 10) as i64,
                    raw: Chunk {
                        r#type: 0,
                        data: Bytes::from(vec![series_id as u8; 256]),
                    },
                })
                .collect::<Vec<_>>();
            TestBlockSeries {
                lset: metric(&format!("series_{series_id}")),
                refs,
                chks,
            }
        })
        .collect()
}

#[test]
// Upstream: pkg/storegateway/series_chunks_test.go::TestLoadingSeriesChunksSetIterator
fn test_loading_series_chunks_set_iterator() {
    let _guard = POOL_TEST_LOCK.lock().unwrap();
    let block1 = TestBlock {
        ulid: Ulid::from_parts(1, 0),
        series: generate_series_entries(10, 0),
    };
    let block2 = TestBlock {
        ulid: Ulid::from_parts(2, 0),
        series: generate_series_entries(10, 10),
    };

    struct Request {
        blocks: Vec<(Ulid, Vec<TestBlockSeries>)>,
        sets: Vec<seriesChunkRefsSet>,
        expected: Vec<seriesChunksSet>,
        add_load_err: Option<String>,
        load_err: Option<String>,
    }

    let s = |b: &TestBlock, i: usize| b.to_series_chunk_refs(i);
    let sc = |b: &TestBlock, i: usize| b.series_chunks(i);
    let mk_set = |series: Vec<seriesChunkRefs>| seriesChunkRefsSet {
        series,
        releasable: false,
    };
    let mk_expected = |series: Vec<seriesChunks>| seriesChunksSet {
        series,
        seriesReleasable: false,
        seriesChunksPool: None,
        chunksReleaser: None,
    };
    let blocks1 = || vec![(block1.ulid, block1.series.clone())];
    let blocks2 = || {
        vec![
            (block1.ulid, block1.series.clone()),
            (block2.ulid, block2.series.clone()),
        ]
    };

    let mut requests = Vec::new();
    requests.push(Request {
        blocks: blocks1(),
        sets: vec![mk_set(vec![s(&block1, 0), s(&block1, 1)])],
        expected: vec![mk_expected(vec![sc(&block1, 0), sc(&block1, 1)])],
        add_load_err: None,
        load_err: None,
    });
    requests.push(Request {
        blocks: blocks1(),
        sets: vec![
            mk_set(vec![s(&block1, 0), s(&block1, 1)]),
            mk_set(vec![s(&block1, 2), s(&block1, 3)]),
        ],
        expected: vec![
            mk_expected(vec![sc(&block1, 0), sc(&block1, 1)]),
            mk_expected(vec![sc(&block1, 2), sc(&block1, 3)]),
        ],
        add_load_err: None,
        load_err: None,
    });
    requests.push(Request {
        blocks: blocks2(),
        sets: vec![mk_set(vec![s(&block1, 0), s(&block2, 1)])],
        expected: vec![mk_expected(vec![sc(&block1, 0), sc(&block2, 1)])],
        add_load_err: None,
        load_err: None,
    });
    requests.push(Request {
        blocks: blocks2(),
        sets: vec![
            mk_set(vec![s(&block1, 0), s(&block1, 1)]),
            mk_set(vec![s(&block2, 0), s(&block2, 1)]),
        ],
        expected: vec![
            mk_expected(vec![sc(&block1, 0), sc(&block1, 1)]),
            mk_expected(vec![sc(&block2, 0), sc(&block2, 1)]),
        ],
        add_load_err: None,
        load_err: None,
    });
    requests.push(Request {
        blocks: blocks2(),
        sets: vec![
            mk_set(vec![s(&block1, 0), s(&block2, 0)]),
            mk_set(vec![s(&block1, 1), s(&block2, 1)]),
        ],
        expected: vec![
            mk_expected(vec![sc(&block1, 0), sc(&block2, 0)]),
            mk_expected(vec![sc(&block1, 1), sc(&block2, 1)]),
        ],
        add_load_err: None,
        load_err: None,
    });
    let mut combined = s(&block1, 0);
    combined.refs.extend(s(&block2, 0).refs);
    let mut combined_expected = sc(&block1, 0);
    combined_expected.chks.extend(sc(&block2, 0).chks);
    requests.push(Request {
        blocks: blocks2(),
        sets: vec![mk_set(vec![combined])],
        expected: vec![mk_expected(vec![combined_expected])],
        add_load_err: None,
        load_err: None,
    });
    requests.push(Request {
        blocks: blocks2(),
        sets: vec![
            mk_set(vec![s(&block1, 0), s(&block1, 1)]),
            mk_set(vec![s(&block2, 0), s(&block2, 1)]),
        ],
        expected: Vec::new(),
        add_load_err: Some("test err".to_string()),
        load_err: None,
    });
    requests.push(Request {
        blocks: blocks2(),
        sets: vec![
            mk_set(vec![s(&block1, 0), s(&block1, 1)]),
            mk_set(vec![s(&block2, 0), s(&block2, 1)]),
        ],
        expected: Vec::new(),
        add_load_err: None,
        load_err: Some("test err".to_string()),
    });

    for request in requests {
        seriesChunksSlicePool().reset();
        chunksSlicePool().reset();
        chunkBytesSlicePool().reset();

        let mut readers: HashMap<Ulid, Box<dyn ChunkReader>> = HashMap::new();
        for (ulid, series) in &request.blocks {
            readers.insert(
                *ulid,
                Box::new(ChunkReaderMock::new(
                    series,
                    request.add_load_err.clone(),
                    request.load_err.clone(),
                )),
            );
        }
        let readers = bucketChunkReaders::new(readers);
        let from = new_slice_series_chunk_refs_set_iterator(None, request.sets);
        let mut set = newLoadingSeriesChunksSetIterator(
            ServiceContext::background(),
            (),
            "tenant".to_string(),
            readers,
            Box::new(from),
            100,
            Arc::new(SafeQueryStats::new()),
        );
        let loaded = read_all(&mut set);
        match &request.add_load_err {
            Some(err) => assert!(set.Err().unwrap_or_default().contains(err)),
            None => match &request.load_err {
                Some(err) => assert!(set.Err().unwrap_or_default().contains(err)),
                None => assert_eq!(None, set.Err()),
            },
        }
        assert_eq!(request.expected.len(), loaded.len());
        for (loaded_set, expected_set) in loaded.iter().zip(request.expected.iter()) {
            assert_eq!(expected_set.series.len(), loaded_set.series.len());
            for (loaded_series, expected_series) in
                loaded_set.series.iter().zip(expected_set.series.iter())
            {
                assert_eq!(expected_series.lset, loaded_series.lset);
                let mut expected_chks = expected_series.chks.clone();
                let mut actual_chks = loaded_series.chks.clone();
                expected_chks.sort_by_key(|c| c.raw.data.clone());
                actual_chks.sort_by_key(|c| c.raw.data.clone());
                assert_eq!(expected_chks, actual_chks);
            }
        }
        for mut loaded_set in loaded {
            loaded_set.release();
        }
        assert_eq!(0, chunkBytesSlicePool().balance.load(Ordering::SeqCst));
        assert_eq!(0, seriesChunksSlicePool().balance.load(Ordering::SeqCst));
        assert!(seriesChunksSlicePool().gets.load(Ordering::SeqCst) > 0);
        assert_eq!(0, chunksSlicePool().balance.load(Ordering::SeqCst));
        assert!(chunksSlicePool().gets.load(Ordering::SeqCst) > 0);
    }
}
fn streaming_label(series: &str, have: &str) -> Labels {
    labels(&[("have_chunk_refs", have), ("series", series)])
}

fn streaming_set(releasable: bool, values: &[&str], have: &str) -> seriesChunkRefsSet {
    seriesChunkRefsSet {
        series: values
            .iter()
            .map(|v| seriesChunkRefs {
                lset: streaming_label(v, have),
                refs: Vec::new(),
            })
            .collect(),
        releasable,
    }
}

type FactoryLog = Arc<Mutex<(usize, seriesIteratorStrategy)>>;

fn factory(
    log: FactoryLog,
    batches: Vec<seriesChunkRefsSet>,
    advance_postings: bool,
) -> seriesChunkRefsIteratorFactory {
    Arc::new(move |strategy, psi| {
        let mut log = log.lock().unwrap();
        log.0 += 1;
        log.1 = strategy;
        assert_eq!(0, psi.nextBatchPostingsOffset);
        if advance_postings && log.0 == 1 {
            while psi.Next() {}
        }
        drop(log);
        Box::new(sliceSeriesChunkRefsSetIterator::new(None, batches.clone()))
    })
}

#[test]
// Upstream: pkg/storegateway/series_refs_streaming_test.go::TestChunksStreamingCachingSeriesChunkRefsSetIterator_ExpectingSingleBatch_HappyPath
fn test_chunks_streaming_single_batch_happy_path() {
    let postings = vec![1, 2, 3];
    let first = streaming_set(true, &["1", "2", "3"], "yes");
    let log = Arc::new(Mutex::new((0, seriesIteratorStrategy::default())));
    let mut it = newChunksStreamingCachingSeriesChunkRefsSetIterator(
        defaultStrategy,
        postings,
        4,
        factory(log.clone(), vec![first.clone()], false),
    );
    assert_eq!(1, log.lock().unwrap().0);
    assert_eq!(defaultStrategy.withChunkRefs(), log.lock().unwrap().1);
    assert_eq!(None, it.Err());

    let batches = read_all(&mut it);
    assert_eq!(None, it.Err());
    assert_eq!(
        vec![seriesChunkRefsSet {
            series: first.series.clone(),
            releasable: false,
        }],
        batches
    );

    it.PrepareForChunksStreamingPhase();
    assert_eq!(1, log.lock().unwrap().0);
    assert_eq!(None, it.Err());
    let batches = read_all(&mut it);
    assert_eq!(None, it.Err());
    assert_eq!(
        vec![seriesChunkRefsSet {
            series: first.series.clone(),
            releasable: true,
        }],
        batches
    );
}

#[test]
// Upstream: pkg/storegateway/series_refs_streaming_test.go::TestChunksStreamingCachingSeriesChunkRefsSetIterator_ExpectingSingleBatch_InnerIteratorReturnsUnreleasableSet
fn test_chunks_streaming_single_batch_inner_unreleasable() {
    let batch = streaming_set(false, &["1", "2", "3"], "yes");
    let log = Arc::new(Mutex::new((0, seriesIteratorStrategy::default())));
    let mut it = newChunksStreamingCachingSeriesChunkRefsSetIterator(
        defaultStrategy,
        vec![1, 2, 3],
        4,
        factory(log.clone(), vec![batch.clone()], false),
    );
    assert_eq!(vec![batch.clone()], read_all(&mut it));
    assert_eq!(None, it.Err());
    it.PrepareForChunksStreamingPhase();
    assert_eq!(1, log.lock().unwrap().0);
    assert_eq!(vec![batch], read_all(&mut it));
    assert_eq!(None, it.Err());
}

#[test]
// Upstream: pkg/storegateway/series_refs_streaming_test.go::TestChunksStreamingCachingSeriesChunkRefsSetIterator_ExpectingSingleBatch_AllBatchesFilteredOut
fn test_chunks_streaming_single_batch_all_filtered() {
    let log = Arc::new(Mutex::new((0, seriesIteratorStrategy::default())));
    let mut it = newChunksStreamingCachingSeriesChunkRefsSetIterator(
        defaultStrategy,
        vec![1, 2, 3],
        4,
        factory(log.clone(), Vec::new(), false),
    );
    assert_eq!(1, log.lock().unwrap().0);
    assert_eq!(defaultStrategy.withChunkRefs(), log.lock().unwrap().1);
    assert!(read_all(&mut it).is_empty());
    assert_eq!(None, it.Err());
    it.PrepareForChunksStreamingPhase();
    assert_eq!(1, log.lock().unwrap().0);
    assert!(read_all(&mut it).is_empty());
    assert_eq!(None, it.Err());
}

#[test]
// Upstream: pkg/storegateway/series_refs_streaming_test.go::TestChunksStreamingCachingSeriesChunkRefsSetIterator_ExpectingSingleBatch_IteratorReturnsError
fn test_chunks_streaming_single_batch_error() {
    let batch = streaming_set(true, &["1", "2", "3"], "yes");
    let log = Arc::new(Mutex::new((0, seriesIteratorStrategy::default())));
    let calls = log.clone();
    let factory: seriesChunkRefsIteratorFactory = Arc::new(move |strategy, _psi| {
        let mut log = calls.lock().unwrap();
        log.0 += 1;
        log.1 = strategy;
        Box::new(sliceSeriesChunkRefsSetIterator::new(
            Some("something went wrong".to_string()),
            vec![batch.clone()],
        ))
    });
    let mut it = newChunksStreamingCachingSeriesChunkRefsSetIterator(
        defaultStrategy,
        vec![1, 2, 3],
        4,
        factory,
    );
    assert_eq!(1, read_all(&mut it).len());
    assert_eq!(Some("something went wrong".to_string()), it.Err());
    it.PrepareForChunksStreamingPhase();
    assert_eq!(1, log.lock().unwrap().0);
    let _ = read_all(&mut it);
    assert_eq!(Some("something went wrong".to_string()), it.Err());
}

#[test]
// Upstream: pkg/storegateway/series_refs_streaming_test.go::TestChunksStreamingCachingSeriesChunkRefsSetIterator_ExpectingMultipleBatches_HappyPath
fn test_chunks_streaming_multiple_batches_happy_path() {
    let first_no = streaming_set(true, &["1", "2", "3"], "no");
    let second_no = streaming_set(true, &["4", "5", "6"], "no");
    let first_yes = streaming_set(true, &["1", "2", "3"], "yes");
    let second_yes = streaming_set(true, &["4", "5", "6"], "yes");
    let log = Arc::new(Mutex::new((0, seriesIteratorStrategy::default())));
    let calls = log.clone();
    let first_no_c = first_no.clone();
    let second_no_c = second_no.clone();
    let first_yes_c = first_yes.clone();
    let second_yes_c = second_yes.clone();
    let factory: seriesChunkRefsIteratorFactory = Arc::new(move |strategy, psi| {
        let mut log = calls.lock().unwrap();
        log.0 += 1;
        log.1 = strategy;
        assert_eq!(0, psi.nextBatchPostingsOffset);
        if log.0 == 1 {
            while psi.Next() {}
            Box::new(sliceSeriesChunkRefsSetIterator::new(
                None,
                vec![first_no_c.clone(), second_no_c.clone()],
            ))
        } else {
            Box::new(sliceSeriesChunkRefsSetIterator::new(
                None,
                vec![first_yes_c.clone(), second_yes_c.clone()],
            ))
        }
    });
    let mut it = newChunksStreamingCachingSeriesChunkRefsSetIterator(
        defaultStrategy,
        vec![1, 2, 3, 4, 5, 6],
        3,
        factory,
    );
    assert_eq!(1, log.lock().unwrap().0);
    assert_eq!(defaultStrategy.withNoChunkRefs(), log.lock().unwrap().1);
    assert_eq!(None, it.Err());
    assert_eq!(vec![first_no, second_no], read_all(&mut it));
    assert_eq!(None, it.Err());

    it.PrepareForChunksStreamingPhase();
    assert_eq!(2, log.lock().unwrap().0);
    assert_eq!(defaultStrategy.withChunkRefs(), log.lock().unwrap().1);
    assert_eq!(None, it.Err());
    assert_eq!(vec![first_yes, second_yes], read_all(&mut it));
    assert_eq!(None, it.Err());
}

#[test]
// Upstream: pkg/storegateway/series_refs_streaming_test.go::TestChunksStreamingCachingSeriesChunkRefsSetIterator_ExpectingMultipleBatches_AllBatchesFilteredOut
fn test_chunks_streaming_multiple_batches_all_filtered() {
    let log = Arc::new(Mutex::new((0, seriesIteratorStrategy::default())));
    let mut it = newChunksStreamingCachingSeriesChunkRefsSetIterator(
        defaultStrategy,
        vec![1, 2, 3, 4, 5, 6],
        3,
        factory(log.clone(), Vec::new(), false),
    );
    assert_eq!(1, log.lock().unwrap().0);
    assert_eq!(defaultStrategy.withNoChunkRefs(), log.lock().unwrap().1);
    assert!(read_all(&mut it).is_empty());
    assert_eq!(None, it.Err());
    it.PrepareForChunksStreamingPhase();
    assert_eq!(2, log.lock().unwrap().0);
    assert_eq!(defaultStrategy.withChunkRefs(), log.lock().unwrap().1);
    assert!(read_all(&mut it).is_empty());
    assert_eq!(None, it.Err());
}

#[test]
// Upstream: pkg/storegateway/series_refs_streaming_test.go::TestChunksStreamingCachingSeriesChunkRefsSetIterator_ExpectingMultipleBatches_IteratorReturnsError
fn test_chunks_streaming_multiple_batches_error() {
    let calls = Arc::new(Mutex::new(0usize));
    let calls_for_factory = calls.clone();
    let factory: seriesChunkRefsIteratorFactory = Arc::new(move |_strategy, _psi| {
        let mut calls = calls_for_factory.lock().unwrap();
        *calls += 1;
        let err = format!("error #{}", *calls);
        let batch = streaming_set(true, &["1", "2", "3"], "yes");
        Box::new(sliceSeriesChunkRefsSetIterator::new(Some(err), vec![batch]))
    });
    let mut it = newChunksStreamingCachingSeriesChunkRefsSetIterator(
        defaultStrategy,
        vec![1, 2, 3, 4, 5, 6],
        3,
        factory,
    );
    assert_eq!(1, *calls.lock().unwrap());
    let _ = read_all(&mut it);
    assert_eq!(Some("error #1".to_string()), it.Err());
    it.PrepareForChunksStreamingPhase();
    assert_eq!(2, *calls.lock().unwrap());
    let _ = read_all(&mut it);
    assert_eq!(Some("error #2".to_string()), it.Err());
}
