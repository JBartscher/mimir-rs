//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/rewrite.go.

use std::sync::Arc;

use super::roundtrip::{
    HandlerResult, MetricsQueryHandler, MetricsQueryMiddleware, MetricsQueryMiddlewareFunc,
    MetricsQueryRequest,
};

#[derive(Default)]
pub struct RewriteMetrics {
    pub reorder_histogram_aggregation_attempts: u64,
    pub reorder_histogram_aggregation_rewrites: u64,
}

pub fn new_rewrite_middleware(
    enabled: bool,
    metrics: Arc<parking_lot::Mutex<RewriteMetrics>>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(RewriteMiddleware {
            enabled,
            metrics: metrics.clone(),
            next,
        })
    })))
}

struct RewriteMiddleware {
    enabled: bool,
    metrics: Arc<parking_lot::Mutex<RewriteMetrics>>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for RewriteMiddleware {
    fn do_req(&self, ctx: &super::roundtrip::Context, req: &MetricsQueryRequest) -> HandlerResult {
        if !self.enabled {
            return self.next.do_req(ctx, req);
        }
        let mut metrics = self.metrics.lock();
        metrics.reorder_histogram_aggregation_attempts += 1;
        let expr = req.get_cloned_parsed_query()?;
        let _ = expr;
        // The upstream mapper can leave the expression unchanged. This implementation
        // deliberately preserves the same public behavior until the dedicated AST
        // optimization pass is wired in.
        drop(metrics);
        self.next.do_req(ctx, req)
    }
}
