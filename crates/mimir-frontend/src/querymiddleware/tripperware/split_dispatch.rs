//! Ported from pkg/frontend/querymiddleware/split_and_cache.go (doRequests).
use super::{Context, MetricsQueryHandler, MiddlewareError, SplitState};
use crate::querymiddleware::roundtrip::{APIError, APIErrorType, Cancellation};
use parking_lot::Mutex;

pub(super) fn execute(
    parent: &Context,
    next: &dyn MetricsQueryHandler,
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
    let jobs = Mutex::new(states.iter_mut().flat_map(|s| {
        s.downstream_requests
            .iter()
            .zip(s.downstream_responses.iter_mut())
    }));
    let error = Mutex::new(None);
    let worker = || loop {
        if cancel.is_cancelled() {
            break;
        }
        let Some((req, slot)) = jobs.lock().next() else {
            break;
        };
        let child_ctx = memory.child_context(&ctx, req.get_query());
        match next.do_req(&child_ctx, req) {
            Ok(response) => *slot = response,
            Err(err) => {
                let mut first = error.lock();
                if first.is_none() {
                    cancel.cancel(err.to_string());
                    *first = Some(err);
                }
                break;
            }
        }
    };
    let runtime = tokio::runtime::Handle::try_current().ok();
    std::thread::scope(|scope| {
        for _ in 1..count.min(parallelism) {
            // Always keep the caller as a worker, including when the OS cannot
            // create another thread. No partial response is published on error.
            if std::thread::Builder::new()
                .spawn_scoped(scope, || {
                    let _entered = runtime.as_ref().map(|rt| rt.enter());
                    worker();
                })
                .is_err()
            {
                break;
            }
        }
        worker();
    });
    if let Some(err) = error.into_inner() {
        return Err(err);
    }
    if let Some(cause) = cancel.cause() {
        return Err(APIError::new(APIErrorType::Canceled, cause).into());
    }
    Ok(())
}
