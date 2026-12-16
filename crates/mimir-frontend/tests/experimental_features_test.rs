#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/experimental_features_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::block_internal_functions::ApiError;
use mimir_frontend::querymiddleware::experimental_features::*;

fn parse(query: &str) -> mimir_promql::Expr {
    mimir_promql::parse_expr(query)
        .0
        .unwrap_or_else(|| panic!("parse returned no expression for {query:?}"))
}

#[test]
// Upstream: pkg/frontend/querymiddleware/experimental_features_test.go::TestContainedExperimentalFunctions
fn test_contained_experimental_functions() {
    let cases = [
        (
            "mad_over_time(up[5m])",
            vec![("mad_over_time", ExperimentalFeatureType::Function)],
        ),
        (
            "sum(mad_over_time(up[5m])) by (namespace)",
            vec![("mad_over_time", ExperimentalFeatureType::Function)],
        ),
        (
            r#"sort_by_label({__name__=~".+"}, "__name")"#,
            vec![("sort_by_label", ExperimentalFeatureType::Function)],
        ),
        (
            "limitk by (group) (0, up)",
            vec![("limitk", ExperimentalFeatureType::Aggregation)],
        ),
        (
            "limit_ratio(0.5, up)",
            vec![("limit_ratio", ExperimentalFeatureType::Aggregation)],
        ),
        (
            "a + fill(1) b",
            vec![("fill", ExperimentalFeatureType::BinopFillModifier)],
        ),
        (
            "a + fill_left(1) b",
            vec![("fill_left", ExperimentalFeatureType::BinopFillModifier)],
        ),
        (
            "a + fill_right(1) b",
            vec![("fill_right", ExperimentalFeatureType::BinopFillModifier)],
        ),
        (
            "a + fill_left(1) fill_right(2) b",
            vec![
                ("fill_left", ExperimentalFeatureType::BinopFillModifier),
                ("fill_right", ExperimentalFeatureType::BinopFillModifier),
            ],
        ),
        (
            "a + fill_left(1) fill_right(1) b",
            vec![("fill", ExperimentalFeatureType::BinopFillModifier)],
        ),
        (
            "a + fill(NaN) b",
            vec![("fill", ExperimentalFeatureType::BinopFillModifier)],
        ),
        (
            "a + fill_left(NaN) fill_right(NaN) b",
            vec![("fill", ExperimentalFeatureType::BinopFillModifier)],
        ),
        (
            "a + fill_left(NaN) fill_right(1) b",
            vec![
                ("fill_left", ExperimentalFeatureType::BinopFillModifier),
                ("fill_right", ExperimentalFeatureType::BinopFillModifier),
            ],
        ),
        ("sum(up) by (namespace)", vec![]),
        ("metric smoothed", vec![]),
        ("metric[1m] anchored", vec![]),
    ];
    for (query, expected) in cases {
        let expr = parse(query);
        let actual = contained_experimental_features(&expr);
        let mut actual: Vec<_> = actual.into_iter().collect();
        actual.sort();
        let mut expected: Vec<_> = expected
            .into_iter()
            .map(|(name, kind)| (name.to_string(), kind))
            .collect();
        expected.sort();
        assert_eq!(actual, expected, "query={query}");
        for (feature, kind) in expected {
            if !feature.is_empty() {
                let err = create_experimental_feature_error(kind, &feature);
                assert!(err.message.contains(&feature));
            }
        }
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/experimental_features_test.go::TestExperimentalFeaturesMiddleware_ExtendedRangeSelectorSettingIsNoOp
fn test_experimental_features_middleware_extended_range_selector_setting_is_no_op() {
    for enabled in ["", "anchored", "smoothed", "anchored,smoothed", "all"] {
        let limits = StaticExperimentalLimits {
            functions: vec![enabled.to_string()],
            binop_fill_modifiers: vec![enabled.to_string()],
        };
        for query in [
            "rate(metric[2m + 3m] anchored)",
            "rate(metric[2m + 3m] smoothed)",
            "metric smoothed",
            "rate(metric[2m + 3m] offset (2 * 1m))",
        ] {
            let expr = parse(query);
            let req = mimir_frontend::PrometheusRangeQueryRequest::new(
                "/".to_string(),
                vec![],
                1000,
                2000,
                1000,
                Duration::from_secs(300),
                Some(expr),
                Default::default(),
                None,
                String::new(),
                vec![],
            );
            let middleware = ExperimentalFeaturesMiddleware::new(
                vec!["test".to_string()],
                limits.clone(),
                |_| {
                    Ok(
                        mimir_frontend::querymiddleware::results_cache::Response::Prometheus(
                            Default::default(),
                        ),
                    )
                },
            );
            assert!(
                middleware.do_request(req).is_ok(),
                "enabled={enabled} query={query}"
            );
        }
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/experimental_features_test.go::TestExperimentalFunctionsMiddleware_ShouldNotPanicOnNilQueryExpression
fn test_experimental_functions_middleware_should_not_panic_on_nil_query_expression() {
    let limits = StaticExperimentalLimits::default();
    let req = mimir_frontend::PrometheusInstantQueryRequest::new(
        "/".to_string(),
        vec![],
        1000,
        Duration::from_secs(300),
        None,
        Default::default(),
        None,
        String::new(),
        vec![],
    );
    let middleware = ExperimentalFeaturesMiddleware::new(vec!["test".to_string()], limits, |_| {
        Ok(mimir_frontend::querymiddleware::results_cache::Response::default())
    });
    let result =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| middleware.do_request(req)));
    assert!(result.is_ok());
    let err = result
        .ok()
        .and_then(Result::err)
        .unwrap_or_else(|| ApiError::new("internal", "missing error"));
    assert!(err.message.contains("request does not contain a query"));
}
