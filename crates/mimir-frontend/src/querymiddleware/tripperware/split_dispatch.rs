//! Ported from pkg/frontend/querymiddleware/split_and_cache.go (doRequests).
use super::{Context, MetricsQueryHandler, MiddlewareError, SplitState};
use crate::querymiddleware::roundtrip::{
    APIError, APIErrorType, Cancellation, MetricsQueryRequest, Response,
};
use crate::querymiddleware::sharded_queryable::WorkerPool;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Pool for `execute` only. Sharded sub-queries run on `SHARD_POOL`, so nesting
/// split dispatch -> sharding never waits on its own pool.
static SPLIT_POOL: std::sync::LazyLock<WorkerPool> =
    std::sync::LazyLock::new(|| {
        let cpus = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(8);
        WorkerPool::with_limits(
            "frontend-split",
            cpus.clamp(4, 16),
            (cpus * 2).clamp(8, 32),
        )
    });

struct Dispatch {
    next: Arc<dyn MetricsQueryHandler>,
    requests: Vec<MetricsQueryRequest>,
    contexts: Vec<Context>,
    cursor: AtomicUsize,
    responses: Mutex<Vec<Option<Response>>>,
    error: Mutex<Option<MiddlewareError>>,
    cancel: Cancellation,
}

impl Dispatch {
    fn work(&self) {
        loop {
            if self.cancel.is_cancelled() {
                break;
            }
            let index = self.cursor.fetch_add(1, Ordering::Relaxed);
            let Some(req) = self.requests.get(index) else {
                break;
            };
            match self.next.do_req(&self.contexts[index], req) {
                Ok(response) => self.responses.lock()[index] = Some(response),
                Err(err) => {
                    let mut first = self.error.lock();
                    if first.is_none() {
                        self.cancel.cancel(err.to_string());
                        *first = Some(err);
                    }
                    break;
                }
            }
        }
    }
}

pub(super) fn execute(
    parent: &Context,
    next: Arc<dyn MetricsQueryHandler>,
    states: &mut [SplitState],
    parallelism: usize,
    memory: &super::SplitMemory<'_>,
) -> Result<(), MiddlewareError> {
    let count: usize = states.iter().map(|s| s.downstream_requests.len()).sum();
    if count == 0 {
        return Ok(());
    }
    let cancel = Cancellation::child_of(parent.cancellation.as_ref());
    let ctx = parent.clone().with_cancellation(cancel.clone());
    let lens: Vec<usize> = states.iter().map(|s| s.downstream_requests.len()).collect();
    let requests: Vec<MetricsQueryRequest> = states
        .iter_mut()
        .flat_map(|s| std::mem::take(&mut s.downstream_requests))
        .collect();
    let contexts: Vec<Context> = requests
        .iter()
        .map(|req| memory.child_context(&ctx, req.get_query()))
        .collect();
    let dispatch = Arc::new(Dispatch {
        next,
        requests,
        contexts,
        cursor: AtomicUsize::new(0),
        responses: Mutex::new((0..count).map(|_| None).collect()),
        error: Mutex::new(None),
        cancel: cancel.clone(),
    });
    let workers = count.min(parallelism).max(1);
    let tasks: Vec<Box<dyn FnOnce() + Send + 'static>> = (0..workers)
        .map(|_| {
            let dispatch = dispatch.clone();
            Box::new(move || dispatch.work()) as Box<dyn FnOnce() + Send + 'static>
        })
        .collect();
    SPLIT_POOL.run(workers, tasks);

    let error = dispatch.error.lock().take();
    let mut responses = std::mem::take(&mut *dispatch.responses.lock()).into_iter();
    let mut requests = dispatch.requests.iter().cloned();
    for (state, len) in states.iter_mut().zip(lens) {
        state.downstream_requests = requests.by_ref().take(len).collect();
        for slot in state.downstream_responses.iter_mut().take(len) {
            if let Some(Some(response)) = responses.next() {
                *slot = response;
            }
        }
    }
    if let Some(err) = error {
        return Err(err);
    }
    if let Some(cause) = cancel.cause() {
        return Err(APIError::new(APIErrorType::Canceled, cause).into());
    }
    Ok(())
}
