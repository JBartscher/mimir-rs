//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/stats.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_promql::extract_selectors;
use mimir_tsdb::matcher::MatchType;

use super::roundtrip::{
    new_empty_prometheus_response, tenant_ids, Context, HandlerResult, MetricsQueryHandler,
    MetricsQueryMiddleware, MetricsQueryMiddlewareFunc, MetricsQueryRequest, QueryDetails,
    Response,
};

#[derive(Default)]
pub struct QueryStatsCounters {
    pub regexp_matchers: u64,
    pub regexp_matchers_optimized: u64,
    pub consistency: Vec<(String, String)>,
    pub expression_bytes: Vec<(String, usize)>,
}

pub fn new_query_stats_middleware(
    counters: Arc<parking_lot::Mutex<QueryStatsCounters>>,
) -> Arc<dyn MetricsQueryMiddleware> {
    query_stats_middleware(Some(counters), None)
}

pub(crate) fn query_stats_middleware(
    counters: Option<Arc<parking_lot::Mutex<QueryStatsCounters>>>,
    metrics: Option<Arc<super::request_metrics::QueryMiddlewareMetrics>>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(QueryStatsMiddleware {
            counters: counters.clone(),
            metrics: metrics.clone(),
            next,
        })
    })))
}

struct QueryStatsMiddleware {
    counters: Option<Arc<parking_lot::Mutex<QueryStatsCounters>>>,
    metrics: Option<Arc<super::request_metrics::QueryMiddlewareMetrics>>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl QueryStatsMiddleware {
    fn track_regexp_matchers(&self, req: &MetricsQueryRequest) {
        let Ok(expr) = req.get_cloned_parsed_query() else {
            return;
        };
        for selector in extract_selectors(&expr) {
            for matcher in selector {
                if matcher.match_type != MatchType::RegexMatch
                    && matcher.match_type != MatchType::RegexNotMatch
                {
                    continue;
                }
                if let Some(metrics) = &self.metrics {
                    metrics.regexp_matchers.inc();
                    if matcher.is_regex_optimized() {
                        metrics.regexp_matchers_optimized.inc();
                    }
                }
                if let Some(counters) = &self.counters {
                    let mut counters = counters.lock();
                    counters.regexp_matchers += 1;
                    counters.regexp_matchers_optimized += u64::from(matcher.is_regex_optimized());
                }
            }
        }
    }

    fn track_query_expression_size(&self, ctx: &Context, req: &MetricsQueryRequest) {
        let Ok(tenants) = tenant_ids(ctx) else {
            return;
        };
        let len = req.get_query().len();
        let consistency = ctx.read_consistency.as_deref().filter(|level| {
            matches!(
                *level,
                super::codec::READ_CONSISTENCY_EVENTUAL | super::codec::READ_CONSISTENCY_STRONG
            )
        });
        for tenant in tenants {
            if let Some(metrics) = &self.metrics {
                metrics
                    .query_expression_bytes
                    .with_label_values(&[&tenant])
                    .observe(len as f64);
                if let Some(level) = consistency {
                    metrics
                        .queries_consistency
                        .with_label_values(&[&tenant, level])
                        .inc();
                }
            }
            if let Some(counters) = &self.counters {
                let mut counters = counters.lock();
                if let Some(level) = consistency {
                    counters
                        .consistency
                        .push((tenant.clone(), level.to_owned()));
                }
                counters.expression_bytes.push((tenant, len));
            }
        }
    }

    fn populate_query_details(&self, ctx: &Context, req: &MetricsQueryRequest) {
        let Some(details) = &ctx.query_details else {
            return;
        };
        let mut details = details.lock();
        let start = req.get_start();
        let end = req.get_end();
        if details.start == 0 || start < details.start {
            details.start = start;
        }
        if details.end == 0 || end > details.end {
            details.end = end;
        }
        details.step_ms = req.get_step();
        details.lookback_delta = req.get_lookback_delta();
        let (min_t, max_t, ok) = extract_min_max_time(req, req.get_lookback_delta());
        if !ok {
            return;
        }
        if min_t != 0 && (details.min_t == 0 || min_t < details.min_t) {
            details.min_t = min_t;
        }
        if max_t != 0 && (details.max_t == 0 || max_t > details.max_t) {
            details.max_t = max_t;
        }
    }

    fn populate_response_details(&self, ctx: &Context, response: &Response) {
        let Some(details) = &ctx.query_details else {
            return;
        };
        let Some(response) = response.get_prometheus_response() else {
            return;
        };
        let Some(data) = &response.data else {
            return;
        };
        let mut details = details.lock();
        details.response_series_count += data.result.len();
        for stream in &data.result {
            details.response_samples_count += stream.samples.len() + stream.histograms.len();
        }
    }
}

impl MetricsQueryHandler for QueryStatsMiddleware {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        self.track_regexp_matchers(req);
        self.track_query_expression_size(ctx, req);
        self.populate_query_details(ctx, req);
        let response = self.next.do_req(ctx, req)?;
        self.populate_response_details(ctx, &response);
        Ok(response)
    }
}

pub fn extract_min_max_time(
    req: &MetricsQueryRequest,
    lookback_delta: Duration,
) -> (i64, i64, bool) {
    match req {
        MetricsQueryRequest::Range(request) => {
            let Some(expr) = &request.query_expr else {
                return (0, 0, false);
            };
            let (min_t, max_t) = super::model_extra::decode_query_min_max_time(
                expr,
                request.start,
                request.end,
                request.step,
                lookback_delta,
            );
            (min_t, max_t, true)
        }
        MetricsQueryRequest::Instant(request) => {
            let Some(expr) = &request.query_expr else {
                return (0, 0, false);
            };
            let (min_t, max_t) = super::model_extra::decode_query_min_max_time(
                expr,
                request.time,
                request.time,
                0,
                lookback_delta,
            );
            (min_t, max_t, true)
        }
        MetricsQueryRequest::RemoteRead(request) => (request.start + 1, request.end, true),
    }
}

pub fn new_query_details() -> Arc<parking_lot::Mutex<QueryDetails>> {
    Arc::new(parking_lot::Mutex::new(QueryDetails::default()))
}

pub fn mock_handler_with(
    response: Option<Response>,
    error: Option<super::roundtrip::MiddlewareError>,
) -> Arc<dyn MetricsQueryHandler> {
    let handler = move |_: &Context, _: &MetricsQueryRequest| -> HandlerResult {
        match &error {
            Some(err) => Err(err.clone()),
            None => Ok(response
                .clone()
                .unwrap_or_else(new_empty_prometheus_response)),
        }
    };
    Arc::new(handler)
}
