//! Ported from github.com/grafana/mimir/pkg/storegateway/series_refs_streaming.go

#![allow(non_snake_case, non_camel_case_types)]

use std::sync::{Arc, Mutex, RwLock};

use crate::series_refs::{
    iterator, postingsSetsIterator, seriesChunkRefsSet, seriesIteratorStrategy,
};

pub type seriesChunkRefsIteratorFactory = Arc<
    dyn Fn(
            seriesIteratorStrategy,
            &mut postingsSetsIterator,
        ) -> Box<dyn iterator<seriesChunkRefsSet>>
        + Send
        + Sync,
>;

struct CachedBatchState {
    batch: seriesChunkRefsSet,
    have: bool,
}

/// Go: chunksStreamingCachingSeriesChunkRefsSetIterator.
pub struct chunksStreamingCachingSeriesChunkRefsSetIterator {
    pub strategy: seriesIteratorStrategy,
    pub iteratorFactory: seriesChunkRefsIteratorFactory,
    pub postings: Vec<u64>,
    pub batchSize: usize,
    pub it: Box<dyn iterator<seriesChunkRefsSet>>,
    pub expectSingleBatch: bool,
    pub inChunksStreamingPhaseForSingleBatch: bool,
    pub currentBatchIndex: i64,
    cached: Arc<Mutex<CachedBatchState>>,
}

impl chunksStreamingCachingSeriesChunkRefsSetIterator {
    pub fn new(
        strategy: seriesIteratorStrategy,
        postings: Vec<u64>,
        batch_size: usize,
        iterator_factory: seriesChunkRefsIteratorFactory,
    ) -> Self {
        let expect_single_batch = postings.len() <= batch_size;
        let mut psi = postingsSetsIterator::new(postings.clone(), batch_size);
        let initial_strategy = if expect_single_batch {
            strategy.withChunkRefs()
        } else {
            strategy.withNoChunkRefs()
        };
        let it = iterator_factory(initial_strategy, &mut psi);
        Self {
            strategy,
            iteratorFactory: iterator_factory,
            postings,
            batchSize: batch_size,
            it,
            expectSingleBatch: expect_single_batch,
            inChunksStreamingPhaseForSingleBatch: false,
            currentBatchIndex: 0,
            cached: Arc::new(Mutex::new(CachedBatchState {
                batch: seriesChunkRefsSet::default(),
                have: false,
            })),
        }
    }

    pub fn PrepareForChunksStreamingPhase(&mut self) {
        if self.expectSingleBatch {
            self.inChunksStreamingPhaseForSingleBatch = true;
            self.currentBatchIndex = -1;
        } else {
            let mut psi = postingsSetsIterator::new(self.postings.clone(), self.batchSize);
            self.it = (self.iteratorFactory)(self.strategy.withChunkRefs(), &mut psi);
        }
    }

    pub fn prepareForChunksStreamingPhase(&mut self) {
        self.PrepareForChunksStreamingPhase();
    }

    pub fn haveCachedBatch(&self) -> bool {
        self.cached
            .lock()
            .map(|cached| cached.have)
            .unwrap_or(false)
    }
}

impl chunksStreamingCachingSeriesChunkRefsSetIterator {
    fn at_impl(&self) -> seriesChunkRefsSet {
        if self.inChunksStreamingPhaseForSingleBatch {
            let cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
            if self.currentBatchIndex == 0 && cached.have {
                return cached.batch.clone();
            }
            return seriesChunkRefsSet::default();
        }

        let set = self.it.At();
        if self.expectSingleBatch {
            let mut cached = self.cached.lock().unwrap_or_else(|p| p.into_inner());
            cached.batch = set.clone();
            cached.have = true;
            return set.makeUnreleasable();
        }
        set
    }
}

impl iterator<seriesChunkRefsSet> for chunksStreamingCachingSeriesChunkRefsSetIterator {
    fn Next(&mut self) -> bool {
        if self.inChunksStreamingPhaseForSingleBatch && self.haveCachedBatch() {
            self.currentBatchIndex += 1;
            return self.currentBatchIndex < 1;
        }
        self.it.Next()
    }

    fn At(&self) -> seriesChunkRefsSet {
        self.at_impl()
    }

    fn Err(&self) -> Option<String> {
        self.it.Err()
    }
}

pub fn newChunksStreamingCachingSeriesChunkRefsSetIterator(
    strategy: seriesIteratorStrategy,
    postings: Vec<u64>,
    batch_size: usize,
    iterator_factory: seriesChunkRefsIteratorFactory,
) -> chunksStreamingCachingSeriesChunkRefsSetIterator {
    chunksStreamingCachingSeriesChunkRefsSetIterator::new(
        strategy,
        postings,
        batch_size,
        iterator_factory,
    )
}

/// Go: streamingSeriesIterators.
pub struct streamingSeriesIterators {
    pub iterators: Vec<Arc<RwLock<chunksStreamingCachingSeriesChunkRefsSetIterator>>>,
    pub mtx: RwLock<()>,
}

impl Default for streamingSeriesIterators {
    fn default() -> Self {
        Self::new()
    }
}

impl streamingSeriesIterators {
    pub fn new() -> Self {
        Self {
            iterators: Vec::new(),
            mtx: RwLock::new(()),
        }
    }

    pub fn wrapIterator(
        &mut self,
        strategy: seriesIteratorStrategy,
        postings: Vec<u64>,
        batch_size: usize,
        iterator_factory: seriesChunkRefsIteratorFactory,
    ) -> Arc<RwLock<chunksStreamingCachingSeriesChunkRefsSetIterator>> {
        let it = Arc::new(RwLock::new(
            chunksStreamingCachingSeriesChunkRefsSetIterator::new(
                strategy,
                postings,
                batch_size,
                iterator_factory,
            ),
        ));
        let _guard = self.mtx.write().unwrap_or_else(|p| p.into_inner());
        self.iterators.push(it.clone());
        it
    }

    pub fn prepareForChunksStreamingPhase(
        &mut self,
    ) -> Vec<Arc<RwLock<chunksStreamingCachingSeriesChunkRefsSetIterator>>> {
        for it in &self.iterators {
            if let Ok(mut it) = it.write() {
                it.PrepareForChunksStreamingPhase();
            }
        }
        self.iterators.clone()
    }
}

pub fn newStreamingSeriesIterators() -> streamingSeriesIterators {
    streamingSeriesIterators::new()
}
