#![allow(clippy::unwrap_used)]
//! Regression tests for pkg/frontend/{labelaccess,querymiddleware} tripperware assembly.

use mimir_frontend::labelaccess::{self, HTTP_HEADER_KEY};
use mimir_frontend::querymiddleware::{
    codec::{Codec, READ_CONSISTENCY_OFFSETS_HEADER},
    limits::MockLimits,
    query_blocker::BlockedQuery,
    read_consistency::SingleClusterReadConsistencyOffsetsReader,
    request_blocker::BlockedRequest,
    roundtrip::{Config, MiddlewareError},
    tripperware::TripperwareBuilder,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn builder(limits: MockLimits) -> TripperwareBuilder {
    TripperwareBuilder::new(Config::default(), Arc::new(limits), Codec::default())
}

fn request(path: &str) -> http::Request<Vec<u8>> {
    http::Request::builder()
        .uri(path)
        .header("X-Scope-OrgID", "test")
        .body(vec![])
        .unwrap()
}

fn success() -> http::Response<Vec<u8>> {
    http::Response::builder()
        .header("Content-Type", "application/json")
        .body(br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec())
        .unwrap()
}

#[test]
fn trusted_policy_is_reinjected_after_query_reencoding() {
    let mut req = request("/api/v1/query?query=demo");
    let policies = labelaccess::extract_label_matchers_slice(&[
        "test:%7Bscope=%22a%22%7D".into(),
        "test:%7Bscope=%22b%22%7D".into(),
    ])
    .unwrap();
    req.extensions_mut().insert(policies.clone());
    let next = Arc::new(move |req: &http::Request<Vec<u8>>| {
        assert_eq!(req.headers().get_all(HTTP_HEADER_KEY).iter().count(), 2);
        assert_eq!(
            labelaccess::extract_label_matchers_http(req.headers()).unwrap(),
            policies
        );
        Ok(success())
    });
    builder(MockLimits::default()).build()(next)
        .round_trip(&req)
        .unwrap();
}

#[test]
fn metadata_and_exemplar_dispatch_materializes_trusted_policy() {
    use labelaccess::tripperware::{extract_policy_to_extensions, LbacTripperware};

    let policies = labelaccess::extract_label_matchers_slice(&[
        "test:%7Bscope=%22a%22%7D".into(),
        "test:%7Bscope=%22b%22%7D".into(),
    ])
    .unwrap();
    for uri in [
        "/prometheus/api/v1/labels",
        "/prometheus/api/v1/label/job/values",
        "/prometheus/api/v1/series?match%5B%5D=demo",
        "/prometheus/api/v1/query_exemplars?query=demo",
    ] {
        let mut req = request(uri);
        let mut extensions = http::Extensions::new();
        extensions.insert(policies.clone());
        assert!(!req.headers().contains_key(HTTP_HEADER_KEY));
        extract_policy_to_extensions(req.headers(), req.uri().path(), &mut extensions).unwrap();
        *req.extensions_mut() = extensions;
        let called = Arc::new(AtomicUsize::new(0));
        let next = Arc::new({
            let policies = policies.clone();
            let called = called.clone();
            move |req: &http::Request<Vec<u8>>| {
                called.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    labelaccess::extract_label_matchers_http(req.headers()).unwrap(),
                    policies,
                    "{uri}"
                );
                Ok(http::Response::builder()
                    .header("Content-Type", "application/json")
                    .body(br#"{"status":"success","data":[]}"#.to_vec())
                    .unwrap())
            }
        });
        LbacTripperware::wrap(builder(MockLimits::default()).build()(next))
            .round_trip(&req)
            .unwrap();
        assert_eq!(called.load(Ordering::SeqCst), 1, "{uri}");
    }
}

#[test]
fn strong_default_sets_one_offset_on_encoded_metric_request() {
    let calls = Arc::new(AtomicUsize::new(0));
    let reader = SingleClusterReadConsistencyOffsetsReader::new("test-topic", {
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok([(0, 42)].into_iter().collect())
        }
    });
    let next = Arc::new(|req: &http::Request<Vec<u8>>| {
        assert_eq!(
            req.headers()
                .get_all(READ_CONSISTENCY_OFFSETS_HEADER)
                .iter()
                .collect::<Vec<_>>(),
            ["v1=0:42"]
        );
        Ok(success())
    });
    let limits = MockLimits {
        ingest_storage_read_consistency: "strong".into(),
        ..Default::default()
    };
    let chain = builder(limits)
        .with_read_consistency_offsets_reader(Arc::new(reader), None)
        .build()(next);
    chain
        .round_trip(&request("/api/v1/query?query=demo"))
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn metadata_cache_hit_does_not_wait_for_offsets_again() {
    let calls = Arc::new(AtomicUsize::new(0));
    let reader = SingleClusterReadConsistencyOffsetsReader::new("test-topic", {
        let calls = calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok([(0, 42)].into_iter().collect())
        }
    });
    let limits = MockLimits {
        ingest_storage_read_consistency: "strong".into(),
        results_cache_ttl_for_cardinality_query: std::time::Duration::from_secs(3600),
        ..Default::default()
    };
    let mut builder = builder(limits)
        .with_cache(Some(Arc::new(mimir_cache::InstrumentedMockCache::new())))
        .with_read_consistency_offsets_reader(Arc::new(reader), None);
    builder.config.cache_results = true;
    let chain = builder.build()(Arc::new(|req: &http::Request<Vec<u8>>| {
        assert_eq!(req.headers()[READ_CONSISTENCY_OFFSETS_HEADER], "v1=0:42");
        Ok(http::Response::new(b"cached".to_vec()))
    }));
    for _ in 0..2 {
        assert_eq!(
            chain
                .round_trip(&request("/api/v1/cardinality/label_names"))
                .unwrap()
                .body(),
            b"cached"
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn blocker_counters_are_registered_and_labelled_by_rejecting_tenant() {
    let registry = prometheus::Registry::new();
    let next = Arc::new(
        |_: &http::Request<Vec<u8>>| -> Result<http::Response<Vec<u8>>, MiddlewareError> {
            panic!("blocked request reached downstream")
        },
    );
    let chain = builder(MockLimits::default())
        .with_rejection_metrics(&registry)
        .unwrap()
        .with_blocked_queries(Arc::new(|_| {
            vec![BlockedQuery {
                pattern: "demo".into(),
                ..Default::default()
            }]
        }))
        .with_blocked_requests(Arc::new(|_| {
            vec![BlockedRequest {
                path: "/blocked".into(),
                ..Default::default()
            }]
        }))
        .build()(next);
    assert!(chain
        .round_trip(&request("/api/v1/query?query=demo"))
        .unwrap_err()
        .to_string()
        .contains("err-mimir-query-blocked"));
    assert!(chain
        .round_trip(&request("/blocked"))
        .unwrap_err()
        .to_string()
        .contains("err-mimir-request-blocked"));
    let mut bytes = Vec::new();
    prometheus::Encoder::encode(
        &prometheus::TextEncoder::new(),
        &registry.gather(),
        &mut bytes,
    )
    .unwrap();
    let text = String::from_utf8(bytes).unwrap();
    assert!(text.contains(r#"cortex_query_frontend_rejected_requests_total{user="test"} 1"#));
    assert!(text.contains(
        r#"cortex_query_frontend_rejected_queries_total{reason="blocked",user="test"} 1"#
    ));
}

// Upstream: pkg/frontend/querymiddleware/roundtrip.go routes series and labels requests through
// request validation only, so the downstream response reaches the client unchanged.
#[test]
fn series_and_label_values_responses_pass_through_unchanged() {
    let body = br#"{"status":"success","data":[{"__name__":"up","job":"a"}]}"#.to_vec();
    for uri in [
        "/prometheus/api/v1/series?match%5B%5D=up",
        "/prometheus/api/v1/label/job/values",
        "/prometheus/api/v1/labels",
    ] {
        let next = Arc::new({
            let body = body.clone();
            move |_: &http::Request<Vec<u8>>| {
                Ok(http::Response::builder()
                    .header("Content-Type", "application/json")
                    .header("X-Downstream", "kept")
                    .body(body.clone())
                    .unwrap())
            }
        });
        let response = builder(MockLimits::default()).build()(next)
            .round_trip(&request(uri))
            .unwrap();
        assert_eq!(body, *response.body(), "{uri}");
        assert_eq!("kept", response.headers()["X-Downstream"], "{uri}");
    }
}
