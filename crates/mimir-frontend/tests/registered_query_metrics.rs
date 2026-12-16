#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/{roundtrip,stats,step_align,labels_query_optimizer}_test.go.

use mimir_frontend::querymiddleware::{
    codec::Codec,
    limits::MockLimits,
    request_metrics::QueryMiddlewareMetrics,
    roundtrip::{Config, MiddlewareError, RoundTripper},
    tripperware::TripperwareBuilder,
};
use prometheus::{Encoder, Registry, TextEncoder};
use std::sync::Arc;

fn chain(next: Arc<dyn RoundTripper>, registry: &Registry) -> Arc<dyn RoundTripper> {
    let metrics = Arc::new(QueryMiddlewareMetrics::new(registry));
    let limits = Arc::new(MockLimits {
        align_queries_with_step: true,
        labels_query_optimizer_enabled: true,
        ..Default::default()
    });
    TripperwareBuilder::new(
        Config {
            use_mqe_for_splitting_and_caching_results: true,
            ..Default::default()
        },
        limits,
        Codec::default(),
    )
    .with_request_metrics(metrics)
    .build()(next)
}

fn scrape(registry: &Registry) -> String {
    let mut out = Vec::new();
    TextEncoder::new()
        .encode(&registry.gather(), &mut out)
        .unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn range_middleware_exports_timings_adjustments_and_per_tenant_stats() {
    let registry = Registry::new();
    let chain = chain(
        Arc::new(|r: &http::Request<Vec<u8>>| {
            let query = r.uri().query().unwrap();
            assert!(query.contains("start=100"), "{query}");
            assert!(query.contains("end=120"), "{query}");
            Ok(http::Response::builder()
                .header("content-type", "application/json")
                .body(
                    br#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#.to_vec(),
                )
                .unwrap())
        }),
        &registry,
    );
    let req = http::Request::builder()
        .uri("/api/v1/query_range?query=up&start=101&end=121&step=10")
        .header("X-Scope-OrgID", "a|b")
        .header("X-Read-Consistency", "eventual")
        .body(vec![])
        .unwrap();
    chain.round_trip(&req).unwrap();
    let metrics = scrape(&registry);
    assert!(metrics.contains(r#"cortex_frontend_query_range_duration_seconds_count{method="step_align",status_code="200"} 1"#));
    for user in ["a", "b"] {
        for line in [
            format!(
                r#"cortex_query_frontend_non_step_aligned_queries_adjusted_total{{user="{user}"}} 1"#
            ),
            format!(r#"cortex_query_frontend_queries_expression_bytes_sum{{user="{user}"}} 2"#),
            format!(
                r#"cortex_query_frontend_queries_consistency_total{{consistency="eventual",user="{user}"}} 1"#
            ),
        ] {
            assert!(metrics.contains(&line), "missing {line}");
        }
    }
    assert!(!metrics.contains(r#"user="a|b""#));
}

#[test]
fn timing_classifies_even_bad_data_as_500() {
    let registry = Registry::new();
    let chain = chain(
        Arc::new(|_: &http::Request<Vec<u8>>| Err(MiddlewareError::bad_data("bad query"))),
        &registry,
    );
    let req = http::Request::builder()
        .uri("/api/v1/query_range?query=up&start=100&end=120&step=10")
        .header("X-Scope-OrgID", "a")
        .body(vec![])
        .unwrap();
    assert!(chain.round_trip(&req).is_err());
    let metrics = scrape(&registry);
    assert!(metrics.contains(r#"cortex_frontend_query_range_duration_seconds_count{method="step_align",status_code="500"} 1"#));
    assert!(!metrics.contains("cortex_query_frontend_non_step_aligned_queries_adjusted_total{"));
    assert!(!metrics.contains("cortex_query_frontend_queries_consistency_total{"));
}

#[test]
fn optimizer_reencodes_form_post_and_counts_successful_rewrite_on_registry() {
    let registry = Registry::new();
    let chain = chain(
        Arc::new(|req: &http::Request<Vec<u8>>| {
            assert_eq!(req.method(), http::Method::GET);
            assert!(req.body().is_empty());
            assert_eq!(req.headers()["X-Scope-OrgID"], "a");
            let params: std::collections::HashMap<_, _> =
                url::form_urlencoded::parse(req.uri().query().unwrap().as_bytes()).collect();
            assert_eq!(params["limit"], "2");
            assert_eq!(params["match[]"], r#"{job="x"}"#);
            Ok(http::Response::builder()
                .header("content-type", "application/json")
                .body(br#"{"status":"success","data":[]}"#.to_vec())
                .unwrap())
        }),
        &registry,
    );
    let req = http::Request::builder()
        .method("POST")
        .uri("/api/v1/labels?limit=2")
        .header("X-Scope-OrgID", "a")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(b"match%5B%5D=%7Bjob%3D%22x%22%2Cenv%3D~%22.*%22%7D".to_vec())
        .unwrap();
    chain.round_trip(&req).unwrap();
    let metrics = scrape(&registry);
    for suffix in [
        "queries_total 1",
        "queries_rewritten_total 1",
        "queries_failed_total 0",
    ] {
        assert!(metrics.contains(&format!("cortex_query_frontend_labels_optimizer_{suffix}")));
    }
}
