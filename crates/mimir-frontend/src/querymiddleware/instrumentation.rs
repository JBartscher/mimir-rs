//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/instrumentation.go.

use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;

use super::roundtrip::{
    HandlerResult, MetricsQueryHandler, MetricsQueryMiddleware, MetricsQueryMiddlewareFunc,
    MetricsQueryRequest,
};

#[derive(Default)]
pub struct InstrumentMiddlewareMetrics {
    duration: Option<prometheus::HistogramVec>,
    inner: Mutex<Vec<(String, f64)>>,
}

impl InstrumentMiddlewareMetrics {
    pub fn records(&self) -> Vec<(String, f64)> {
        self.inner.lock().clone()
    }

    pub(crate) fn registered(duration: prometheus::HistogramVec) -> Self {
        Self {
            duration: Some(duration),
            ..Self::default()
        }
    }

    fn record(&self, name: &str, success: bool, elapsed_seconds: f64) {
        if let Some(duration) = &self.duration {
            duration
                .with_label_values(&[name, if success { "200" } else { "500" }])
                .observe(elapsed_seconds);
        } else {
            self.inner.lock().push((name.to_owned(), elapsed_seconds));
        }
    }
}

pub fn new_instrument_middleware_metrics() -> Arc<InstrumentMiddlewareMetrics> {
    Arc::new(InstrumentMiddlewareMetrics::default())
}

pub fn new_instrument_middleware(
    name: impl Into<String>,
    metrics: Arc<InstrumentMiddlewareMetrics>,
) -> Arc<dyn MetricsQueryMiddleware> {
    let name = name.into();
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(
        move |next: Arc<dyn MetricsQueryHandler>| {
            Arc::new(InstrumentedHandler {
                next,
                name: name.clone(),
                metrics: metrics.clone(),
            })
        },
    )))
}

struct InstrumentedHandler {
    next: Arc<dyn MetricsQueryHandler>,
    name: String,
    metrics: Arc<InstrumentMiddlewareMetrics>,
}

impl MetricsQueryHandler for InstrumentedHandler {
    fn do_req(&self, ctx: &super::roundtrip::Context, req: &MetricsQueryRequest) -> HandlerResult {
        let start = Instant::now();
        let result: HandlerResult = self.next.do_req(ctx, req);
        self.metrics
            .record(&self.name, result.is_ok(), start.elapsed().as_secs_f64());
        result
    }
}
