#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/labels_query_optimizer_test.go.

use std::sync::Arc;

use mimir_frontend::querymiddleware::labels_query_optimizer::{
    new_labels_query_optimizer, optimize_labels_request_matchers, LabelsOptimizerMetrics,
};
use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::roundtrip::{MiddlewareError, RoundTripper};

fn downstream(
    response: Arc<parking_lot::Mutex<Option<http::Request<Vec<u8>>>>>,
) -> Arc<dyn RoundTripper> {
    Arc::new(move |req: &http::Request<Vec<u8>>| {
        *response.lock() = Some(req.clone());
        Ok(http::Response::builder()
            .status(200)
            .body(Vec::new())
            .unwrap_or_else(|_| http::Response::new(Vec::new())))
    })
}

// Upstream: pkg/frontend/querymiddleware/labels_query_optimizer_test.go::TestLabelsQueryOptimizer_RoundTrip
#[test]
fn test_labels_query_optimizer_round_trip() {
    let cases = [
        (
            true,
            "/api/v1/labels?match[]=%7B__name__%21%3D%22%22%2C%20job%3D%22prometheus%22%7D&start=123&end=456&limit=10",
            true,
            "job%3D%22prometheus%22",
        ),
        (
            true,
            "/api/v1/labels?match[]=%7Bjob%3D~%22.*%22%2C%20env%3D%22prod%22%7D",
            true,
            "env%3D%22prod%22",
        ),
        (
            true,
            "/api/v1/labels?match[]=%7Bjob%3D%22prometheus%22%7D",
            false,
            "job%3D%22prometheus%22",
        ),
        (
            true,
            "/api/v1/labels?match[]=%7B%7D&match[]=%7B__name__%21%3D%22%22%2C%20job%3D%22prometheus%22%7D",
            false,
            "__name__%21%3D%22%22",
        ),
        (
            true,
            "/api/v1/series?match[]=%7B__name__%21%3D%22%22%2C%20job%3D%22prometheus%22%7D",
            false,
            "__name__%21%3D%22%22",
        ),
        (
            false,
            "/api/v1/labels?match[]=%7B__name__%21%3D%22%22%2C%20job%3D%22prometheus%22%7D",
            false,
            "__name__%21%3D%22%22",
        ),
    ];

    for (enabled, uri, expected_optimized, expected_fragment) in cases {
        let captured = Arc::new(parking_lot::Mutex::new(None));
        let limits = Arc::new(MockLimits {
            labels_query_optimizer_enabled: enabled,
            ..Default::default()
        });
        let metrics = Arc::new(LabelsOptimizerMetrics::default());
        let optimizer =
            new_labels_query_optimizer(limits, downstream(captured.clone()), metrics.clone());
        let req = http::Request::builder()
            .uri(uri)
            .header("X-Scope-OrgID", "user-1")
            .body(Vec::new())
            .expect("request");
        let result: Result<_, MiddlewareError> = optimizer.round_trip(&req);
        assert!(result.is_ok(), "{uri}: {result:?}");
        let downstream = captured.lock().clone().expect("downstream request");
        let query = downstream.uri().query().unwrap_or_default();
        assert!(
            query.contains(expected_fragment),
            "expected {expected_fragment:?} in {query:?}"
        );
        assert_eq!(
            metrics.rewritten.load(std::sync::atomic::Ordering::Relaxed),
            u64::from(expected_optimized)
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/labels_query_optimizer_test.go::TestOptimizeLabelsRequestMatchers
#[test]
fn test_optimize_labels_request_matchers() {
    let cases: Vec<(Vec<&str>, Vec<&str>, bool, bool)> = vec![
        (vec![], vec![], false, false),
        (vec![r#"{__name__!=""}"#], vec![], true, false),
        (
            vec![r#"{__name__!="", job="prometheus"}"#],
            vec![r#"{job="prometheus"}"#],
            true,
            false,
        ),
        (
            vec![r#"{__name__!="", job="prometheus", instance="localhost:9090"}"#],
            vec![r#"{job="prometheus",instance="localhost:9090"}"#],
            true,
            false,
        ),
        (
            vec![r#"{job="prometheus"}"#],
            vec![r#"{job="prometheus"}"#],
            false,
            false,
        ),
        (
            vec![r#"{__name__=~"down.*"}"#],
            vec![r#"{__name__=~"down.*"}"#],
            false,
            false,
        ),
        (
            vec![
                r#"{__name__!="", job="prometheus"}"#,
                r#"{__name__="up"}"#,
                r#"{__name__!=""}"#,
                r#"{instance="localhost"}"#,
            ],
            vec![],
            true,
            false,
        ),
        (
            vec![
                r#"{__name__!="", job="prometheus"}"#,
                r#"{__name__!="", instance="localhost"}"#,
            ],
            vec![r#"{job="prometheus"}"#, r#"{instance="localhost"}"#],
            true,
            false,
        ),
        (vec![r#"{}"#], vec![r#"{}"#], false, false),
        (
            vec!["{}", r#"{job="prometheus:9090",path="/metrics"}"#],
            vec!["{}", r#"{job="prometheus:9090",path="/metrics"}"#],
            false,
            false,
        ),
        (
            vec!["{}", r#"{__name__!="", job="prometheus:9090"}"#],
            vec!["{}", r#"{__name__!="", job="prometheus:9090"}"#],
            false,
            false,
        ),
        (
            vec![r#"{__name__!="", "strange-label"="value"}"#],
            vec![r#"{"strange-label"="value"}"#],
            true,
            false,
        ),
        (
            vec![r#"{__name__!="", job="测试", env="🚀"}"#],
            vec![r#"{job="测试",env="🚀"}"#],
            true,
            false,
        ),
        (
            vec![r#"{__name__!="", job="test\"with\"quotes"}"#],
            vec![r#"{job="test\"with\"quotes"}"#],
            true,
            false,
        ),
        (vec!["{invalid syntax"], vec![], false, true),
        (vec![r#"{job=~"[invalid"}"#], vec![], false, true),
        (vec![r#"{job=~".*"}"#], vec![r#"{job=~".*"}"#], false, false),
        (
            vec![r#"{job=~".*", env="prod"}"#],
            vec![r#"{env="prod"}"#],
            true,
            false,
        ),
        (
            vec![r#"{__name__!="", job=~".*", env="prod"}"#],
            vec![r#"{env="prod"}"#],
            true,
            false,
        ),
    ];

    for (input, expected, expected_optimized, expected_error) in cases {
        let actual = optimize_labels_request_matchers(
            &input
                .iter()
                .map(|value| (*value).to_string())
                .collect::<Vec<_>>(),
        );
        if expected_error {
            assert!(actual.is_err(), "input {input:?}");
            continue;
        }
        let (actual, optimized) = actual.expect("optimization");
        assert_eq!(optimized, expected_optimized, "input {input:?}");
        assert_eq!(
            actual,
            expected
                .iter()
                .map(|value| (*value).to_string())
                .collect::<Vec<_>>(),
            "input {input:?}"
        );
    }
}
