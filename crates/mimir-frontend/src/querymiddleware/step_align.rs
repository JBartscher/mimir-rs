//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/step_align.go.

use std::sync::Arc;

use super::limits::{all_true_per_tenant, Limits};
use super::roundtrip::{
    tenant_ids, HandlerResult, MetricsQueryHandler, MetricsQueryMiddleware,
    MetricsQueryMiddlewareFunc, MetricsQueryRequest,
};

pub fn new_step_align_middleware(limits: Arc<dyn Limits>) -> Arc<dyn MetricsQueryMiddleware> {
    step_align_middleware(limits, None)
}

pub(crate) fn step_align_middleware(
    limits: Arc<dyn Limits>,
    metrics: Option<Arc<super::request_metrics::QueryMiddlewareMetrics>>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(StepAlignMiddleware {
            limits: limits.clone(),
            metrics: metrics.clone(),
            next,
        })
    })))
}

struct StepAlignMiddleware {
    metrics: Option<Arc<super::request_metrics::QueryMiddlewareMetrics>>,
    limits: Arc<dyn Limits>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for StepAlignMiddleware {
    fn do_req(&self, ctx: &super::roundtrip::Context, req: &MetricsQueryRequest) -> HandlerResult {
        let Ok(tenants) = tenant_ids(ctx) else {
            return self.next.do_req(ctx, req);
        };
        let step = req.get_step();
        if step == 0 {
            return self.next.do_req(ctx, req);
        }
        let start = (req.get_start() / step) * step;
        let end = (req.get_end() / step) * step;
        if start == req.get_start() && end == req.get_end() {
            return self.next.do_req(ctx, req);
        }
        if let Some(metrics) = &self.metrics {
            metrics.non_step_aligned.inc();
        }
        if !all_true_per_tenant(&tenants, |tenant| {
            self.limits.align_queries_with_step(tenant)
        }) {
            return self.next.do_req(ctx, req);
        }
        if let Some(metrics) = &self.metrics {
            for tenant in &tenants {
                metrics
                    .non_step_aligned_adjusted
                    .with_label_values(&[tenant])
                    .inc();
            }
        }
        self.next.do_req(ctx, &req.with_start_end(start, end)?)
    }
}

pub fn is_request_step_aligned(req: &MetricsQueryRequest) -> bool {
    let step = req.get_step();
    if step == 0 {
        return true;
    }
    req.get_start() % step == 0 && req.get_end() % step == 0
}

pub fn aligned_start_end(start: i64, end: i64, step: i64) -> (i64, i64) {
    if step == 0 {
        return (start, end);
    }
    ((start / step) * step, (end / step) * step)
}
