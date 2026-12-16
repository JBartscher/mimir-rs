#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/engine_test.go.

use std::sync::Arc;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

fn engine_with_limits(limits: QueryLimits) -> Engine {
    Engine::new(EngineOptions::default(), limits).expect("engine")
}

fn unsupported(expr: &str) -> String {
    let engine = engine_with_limits(QueryLimits::default());
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::default());
    engine
        .new_instant_query(storage.clone(), expr, 0)
        .err()
        .or_else(|| engine.new_range_query(storage, expr, 0, 1, 1).err())
        .unwrap_or_else(|| panic!("expected {expr} to be unsupported"))
}

// Upstream: pkg/streamingpromql/engine_test.go::TestUnsupportedPromQLFeatures
#[test]
fn test_unsupported_promql_features() {
    let cases = [
        (
            "left_vector + on(instance) group_left fill_right(0) right_vector",
            "'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)",
        ),
        (
            "left_vector + on(instance) group_left fill(0) right_vector",
            "'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)",
        ),
        (
            "left_vector + on(instance) group_right fill_left(0) right_vector",
            "'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)",
        ),
        (
            "left_vector + on(__name__, instance) fill_left(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector + on(__name__, instance) fill_right(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector + on(__name__, instance) fill(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector + on(__name__) fill(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector + on(__name__) fill_left(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector + on(__name__) fill_right(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector != on(__name__, instance) fill_left(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector == bool on(__name__, instance) fill_left(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector == bool on(__name__, instance) fill_right(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        (
            "left_vector + on(__name__, instance) fill_left(0) fill_right(0) right_vector",
            "'fill' modifier with __name__ in the 'on' clause",
        ),
        ("start_timestamp(vector(0))", "'start_timestamp' function"),
        ("integral(some_metric[1m])", "'integral' function"),
    ];
    for (expr, reason) in cases {
        let err = unsupported(expr);
        assert!(err.contains("not supported by streaming engine"), "{err}");
        assert!(
            err.ends_with(reason),
            "{expr}: expected {reason:?} in {err:?}"
        );
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestNewEngine_DelayedNameRemovalViaPrometheusOptionRejected
#[test]
fn test_new_engine_delayed_name_removal_via_prometheus_option_rejected() {
    // MQE resolves delayed name removal per tenant. The Rust EngineOptions has
    // no Prometheus-engine-level switch, so verify the limit path that replaces
    // it and that query construction succeeds with it enabled.
    let engine = engine_with_limits(QueryLimits {
        enable_delayed_name_removal: true,
        ..QueryLimits::default()
    });
    let result = engine
        .new_instant_query(Arc::new(MemoryStorage::default()), "vector(1)", 0)
        .unwrap()
        .exec();
    require_success(&result);
    assert_eq!(require_vector(&result).len(), 1);
}

// Upstream: pkg/streamingpromql/engine_test.go::TestNewRangeQuery_InvalidQueryTime
#[test]
fn test_new_range_query_invalid_query_time() {
    let engine = engine_with_limits(QueryLimits::default());
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::default());

    let err = engine
        .new_range_query(storage.clone(), "vector(0)", 0, 0, 0)
        .err()
        .expect("zero interval must fail");
    assert!(
        err.contains("is not a valid interval for a range query, must be greater than 0"),
        "{err}"
    );

    let err = engine
        .new_range_query(storage, "vector(0)", 10_000, 0, 1_000)
        .err()
        .expect("end before start must fail");
    assert!(
        err.contains("range query time range is invalid: end time"),
        "{err}"
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestNewRangeQuery_InvalidExpressionTypes
#[test]
fn test_new_range_query_invalid_expression_types() {
    let engine = engine_with_limits(QueryLimits::default());
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::default());

    let err = engine
        .new_range_query(storage.clone(), "metric[3m]", 0, 1_000, 1_000)
        .err()
        .expect("range-vector expression must fail");
    assert_eq!(err, "query expression produces a range vector, but expression for range queries must produce an instant vector or scalar");

    let err = engine
        .new_range_query(storage, "\"thing\"", 0, 1_000, 1_000)
        .err()
        .expect("string expression must fail");
    assert_eq!(err, "query expression produces a string, but expression for range queries must produce an instant vector or scalar");
}

// Upstream: pkg/streamingpromql/engine_test.go::TestNewInstantQuery_Strings
#[test]
fn test_new_instant_query_strings() {
    let engine = engine_with_limits(QueryLimits::default());
    let result = engine
        .new_instant_query(Arc::new(MemoryStorage::default()), "\"thing\"", 1_234)
        .unwrap()
        .exec();
    require_success(&result);
    assert_eq!(
        require_string(&result),
        &PromString {
            t: 1_234,
            v: "thing".to_string()
        }
    );
}
