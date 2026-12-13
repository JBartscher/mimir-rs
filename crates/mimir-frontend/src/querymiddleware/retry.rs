//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/retry.go.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::querymiddleware::roundtrip::{
    APIErrorType, Context, HandlerResult, MetricsQueryHandler, MetricsQueryMiddleware,
    MetricsQueryMiddlewareFunc, MiddlewareError,
};

pub trait RetryObserver: Send + Sync {
    fn observe(&self, retries: f64);
}

impl<F> RetryObserver for F
where
    F: Fn(f64) + Send + Sync,
{
    fn observe(&self, retries: f64) {
        self(retries)
    }
}

#[derive(Default)]
pub struct RecordingRetryObserver {
    pub retries: AtomicUsize,
}

impl RetryObserver for RecordingRetryObserver {
    fn observe(&self, retries: f64) {
        self.retries.store(retries as usize, Ordering::SeqCst);
    }
}

pub fn new_retry_middleware(
    max_retries: usize,
    metrics: Arc<dyn RetryObserver>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(RetryMiddleware {
            next,
            max_retries,
            metrics: metrics.clone(),
        })
    })))
}

struct RetryMiddleware {
    next: Arc<dyn MetricsQueryHandler>,
    max_retries: usize,
    metrics: Arc<dyn RetryObserver>,
}

impl MetricsQueryHandler for RetryMiddleware {
    fn do_req(
        &self,
        ctx: &Context,
        req: &crate::querymiddleware::roundtrip::MetricsQueryRequest,
    ) -> HandlerResult {
        do_with_retries(ctx, self.max_retries, self.metrics.as_ref(), || {
            self.next.do_req(ctx, req)
        })
    }
}

pub fn is_retryable_api_error(error_type: APIErrorType) -> bool {
    error_type == APIErrorType::Internal
}

pub(super) fn new_retry_round_tripper(
    next: Arc<dyn super::roundtrip::RoundTripper>,
    max_retries: usize,
    metrics: Arc<dyn RetryObserver>,
) -> Arc<dyn super::roundtrip::RoundTripper> {
    Arc::new(move |request: &http::Request<Vec<u8>>| {
        let ctx = super::tripperware::context_from_request(request);
        do_with_retries(&ctx, max_retries, metrics.as_ref(), || {
            next.round_trip(request)
        })
    })
}

pub fn do_with_retries_result<T>(
    max_retries: usize,
    metrics: Arc<dyn RetryObserver>,
    operation: impl FnMut() -> Result<T, MiddlewareError>,
) -> Result<T, MiddlewareError> {
    do_with_retries(
        &Context::background(),
        max_retries,
        metrics.as_ref(),
        operation,
    )
}

fn do_with_retries<T>(
    ctx: &Context,
    max_retries: usize,
    metrics: &dyn RetryObserver,
    mut operation: impl FnMut() -> Result<T, MiddlewareError>,
) -> Result<T, MiddlewareError> {
    let mut tries = 0;
    let mut last_error = None;
    let result = loop {
        if tries == max_retries {
            break Err(last_error
                .unwrap_or_else(|| MiddlewareError::internal("retry failed without error")));
        }
        if let Some(cause) = ctx.cancel_cause() {
            break Err(MiddlewareError::from_api(super::roundtrip::APIError::new(
                APIErrorType::Canceled,
                cause,
            )));
        }
        match operation() {
            Err(err)
                if err
                    .api_error
                    .as_ref()
                    .is_none_or(|api| is_retryable_api_error(api.error_type))
                    && err.message != "context canceled" =>
            {
                last_error = Some(err);
                tries += 1;
            }
            result => break result,
        }
    };
    metrics.observe(tries as f64);
    if let Some(stats) =
        ctx.value::<mimir_proto::statspb::SafeStats>(crate::v2::frontend::stats_key())
    {
        stats.add_retries(tries as u32);
    }
    result
}
