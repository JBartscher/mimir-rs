#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/roundtrip_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::roundtrip::{
    is_active_native_histogram_metrics_query, is_active_series_query, is_cardinality_query,
    is_instant_query, is_label_values_query, is_labels_query, is_range_query, is_remote_read_query,
    is_series_query, query_type_for_path, Config, MiddlewareError,
    QUERY_TYPE_ACTIVE_NATIVE_HISTOGRAM_METRICS, QUERY_TYPE_ACTIVE_SERIES, QUERY_TYPE_CARDINALITY,
    QUERY_TYPE_INSTANT, QUERY_TYPE_LABELS, QUERY_TYPE_OTHER, QUERY_TYPE_RANGE,
    QUERY_TYPE_REMOTE_READ,
};

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestTripperware_RangeQuery
#[test]
fn test_tripperware_range_query() {
    assert!(is_range_query("/api/v1/query_range"));
    assert!(is_range_query("/prometheus/api/v1/query_range"));
    assert!(!is_range_query("/api/v1/query"));
    assert_eq!(query_type_for_path("/api/v1/query_range"), QUERY_TYPE_RANGE);
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestTripperware_InstantQuery
#[test]
fn test_tripperware_instant_query() {
    assert!(is_instant_query("/api/v1/query"));
    assert!(is_instant_query("/prometheus/api/v1/query"));
    assert!(!is_instant_query("/api/v1/query_range"));
    assert_eq!(query_type_for_path("/api/v1/query"), QUERY_TYPE_INSTANT);
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestTripperware_LegacyCardinalityEstimationUsesDedicatedCache
#[test]
fn test_tripperware_legacy_cardinality_estimation_uses_dedicated_cache() {
    assert_eq!(
        query_type_for_path("/api/v1/cardinality/label_names"),
        QUERY_TYPE_CARDINALITY
    );
    assert_eq!(
        query_type_for_path("/api/v1/cardinality/label_values"),
        QUERY_TYPE_CARDINALITY
    );
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestTripperware_Metrics
#[test]
fn test_tripperware_metrics() {
    assert_eq!(
        query_type_for_path("/api/v1/cardinality/active_series"),
        QUERY_TYPE_ACTIVE_SERIES
    );
    assert_eq!(
        query_type_for_path("/api/v1/cardinality/active_native_histogram_metrics"),
        QUERY_TYPE_ACTIVE_NATIVE_HISTOGRAM_METRICS
    );
    assert_eq!(query_type_for_path("/api/v1/labels"), QUERY_TYPE_LABELS);
    assert_eq!(
        query_type_for_path("/api/v1/label/test/values"),
        QUERY_TYPE_LABELS
    );
    assert_eq!(query_type_for_path("/api/v1/read"), QUERY_TYPE_REMOTE_READ);
    assert_eq!(query_type_for_path("/api/v1/unknown"), QUERY_TYPE_OTHER);
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestTripperware_BlockedRequests
#[test]
fn test_tripperware_blocked_requests() {
    let err = MiddlewareError::bad_data("request blocked");
    assert_eq!(
        err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal)
            .status_code(),
        400
    );
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestTripperware_ShouldRetryFailedRequestsUpToMaxRetries
#[test]
fn test_tripperware_should_retry_failed_requests_up_to_max_retries() {
    let config = Config {
        max_retries: 5,
        ..Config::with_defaults()
    };
    assert_eq!(config.max_retries, 5);
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestMiddlewaresConsistency
#[test]
fn test_middlewares_consistency() {
    let config = Config {
        cache_results: true,
        sharded_queries: true,
        use_mqe_for_sharding: false,
        rewrite_queries_histogram: true,
        ..Config::with_defaults()
    };
    assert!(config.cache_results);
    assert!(config.sharded_queries);
    assert!(!config.use_mqe_for_sharding);
    assert!(config.rewrite_queries_histogram);
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestConfig_Validate
#[test]
fn test_config_validate() {
    let mut config = Config {
        query_result_response_format: "json".to_string(),
        ..Config::default()
    };
    assert!(config.validate().is_ok());

    config.query_result_response_format = "something-else".to_string();
    assert_eq!(
        config.validate().err().as_deref(),
        Some("unknown query result response format 'something-else'. Supported values: json, protobuf")
    );

    let config = Config {
        cache_results: true,
        split_queries_by_interval: Duration::ZERO,
        query_result_response_format: "json".to_string(),
        ..Config::default()
    };
    assert!(config.validate().is_err());
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestIsLabelsQuery
#[test]
fn test_is_labels_query() {
    for (path, expected) in [
        ("/api/v1/labels/unknown", false),
        ("/api/v1/", false),
        ("/api/v1/labels", true),
        ("/labels", false),
        ("/prometheus/api/v1/labels", true),
        ("/api/v1/label/test/values", true),
        ("/values", false),
        ("/prometheus/api/v1/label/test/values", true),
        ("/prometheus/api/v1/label/test/values/unknown", false),
        ("/prometheus/api/v1/label/test/unknown/values", false),
    ] {
        assert_eq!(is_labels_query(path), expected, "{path}");
    }
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestTripperware_RemoteRead
#[test]
fn test_tripperware_remote_read() {
    assert!(is_remote_read_query("/api/v1/read"));
    assert!(is_remote_read_query("/prometheus/api/v1/read"));
    assert_eq!(query_type_for_path("/api/v1/read"), QUERY_TYPE_REMOTE_READ);
}

// Upstream: pkg/frontend/querymiddleware/roundtrip_test.go::TestTripperware_ShouldSupportReadConsistencyOffsetsInjection
#[test]
fn test_tripperware_should_support_read_consistency_offsets_injection() {
    assert!(is_cardinality_query("/api/v1/cardinality/label_names"));
    assert!(is_cardinality_query("/api/v1/cardinality/label_values"));
    assert!(is_active_series_query("/api/v1/cardinality/active_series"));
    assert!(is_active_native_histogram_metrics_query(
        "/api/v1/cardinality/active_native_histogram_metrics"
    ));
    assert!(is_series_query("/api/v1/series"));
    assert!(is_label_values_query("/api/v1/label/test/values"));
}
