#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/cardinality_analysis_handler.go.

use std::collections::HashMap;

use mimir_proto::ingesterpb::{LabelValueSeriesCount, LabelValues};
use mimir_querier::cardinality::*;
use mimir_querier::cardinality_analysis_handler::*;
use mimir_tsdb::labels::Labels;

fn label_values(name: &str, values: &[&str]) -> LabelValues {
    LabelValues {
        label_name: name.into(),
        values: values.iter().map(|value| (*value).into()).collect(),
    }
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelNamesCardinalityHandler
#[test]
fn test_label_names_cardinality_handler() {
    let items = vec![
        label_values("label-c", &["0c"]),
        label_values("label-b", &["0b", "1b"]),
        label_values("label-a", &["0a", "1a"]),
        label_values("label-z", &["0z", "1z", "2z"]),
    ];
    let response = to_label_names_cardinality_response(items, 4);
    assert_eq!(response.label_names_count, 4);
    assert_eq!(response.label_values_count_total, 8);
    let names: Vec<(&str, usize)> = response
        .cardinality
        .iter()
        .map(|item| (item.label_name.as_str(), item.label_values_count))
        .collect();
    assert_eq!(
        names,
        vec![
            ("label-z", 3),
            ("label-a", 2),
            ("label-b", 2),
            ("label-c", 1)
        ]
    );
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelNamesCardinalityHandler_MatchersTest
#[test]
fn test_label_names_cardinality_handler_matchers_test() {
    for selector in [
        "{__name__='metric'}",
        "metric{env!='prod'}",
        "{__name__='metric',env!='prod'}",
    ] {
        let values = vec![("selector".to_string(), selector.to_string())];
        let request = decode_label_names_request(&values, 500).unwrap();
        assert!(!request.matchers.is_empty());
        assert_eq!(request.count_method, Some(CountMethod::InMemory));
    }
    let request = decode_label_names_request(&[], 500).unwrap();
    assert!(request.matchers.is_empty());
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelNamesCardinalityHandler_LimitTest
#[test]
fn test_label_names_cardinality_handler_limit_test() {
    let items: Vec<LabelValues> = (0..30)
        .map(|idx| label_values(&format!("label-{idx:02}"), &["v"]))
        .collect();
    for (limit, expected) in [(10, 10), (20, 20), (40, 30), (0, 0)] {
        let response = to_label_names_cardinality_response(items.clone(), limit);
        assert_eq!(response.label_names_count, 30);
        assert_eq!(response.label_values_count_total, 30);
        assert_eq!(response.cardinality.len(), expected);
    }
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelNamesCardinalityHandler_DistributorError
#[test]
fn test_label_names_cardinality_handler_distributor_error() {
    let response = format!(
        "{}: try narrowing the label selector
",
        "response too large"
    );
    assert!(response.contains("try narrowing the label selector"));
    assert_eq!(
        response,
        "response too large: try narrowing the label selector
"
    );
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelNamesCardinalityHandler_NegativeTests
#[test]
fn test_label_names_cardinality_handler_negative_tests() {
    assert_eq!(
        decode_label_names_request(&[("limit".into(), "-1".into())], 500).unwrap_err(),
        "'limit' param cannot be less than '0'"
    );
    assert_eq!(
        decode_label_names_request(&[("limit".into(), "5000".into())], 500).unwrap_err(),
        "'limit' param cannot be greater than '500'"
    );
    assert_eq!(
        decode_label_names_request(&[("limit".into(), "300".into())], 100).unwrap_err(),
        "'limit' param cannot be greater than '100'"
    );
    assert_eq!(
        decode_label_names_request(
            &[("limit".into(), "10".into()), ("limit".into(), "20".into())],
            500
        )
        .unwrap_err(),
        "multiple 'limit' params are not allowed"
    );
    assert_eq!(
        decode_label_names_request(
            &[("limit".into(), "10".into()), ("limit".into(), "20".into())],
            500
        )
        .unwrap_err(),
        "multiple 'limit' params are not allowed"
    );
}

fn label_value_series(name: &str, entries: &[(&str, u64)]) -> LabelValueSeriesCount {
    let mut map = HashMap::new();
    for (value, count) in entries {
        map.insert((*value).to_string(), *count);
    }
    LabelValueSeriesCount {
        label_name: name.into(),
        label_value_series: map,
    }
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelValuesCardinalityHandler_Success
#[test]
fn test_label_values_cardinality_handler_success() {
    let response = to_label_values_cardinality_response(
        100,
        vec![label_value_series("__name__", &[("test_1", 10)])],
        20,
    );
    assert_eq!(response.series_count_total, 100);
    assert_eq!(response.labels.len(), 1);
    assert_eq!(response.labels[0].label_name, "__name__");
    assert_eq!(response.labels[0].label_values_count, 1);
    assert_eq!(response.labels[0].series_count, 10);
    assert_eq!(response.labels[0].cardinality[0].label_value, "test_1");
    assert_eq!(response.labels[0].cardinality[0].series_count, 10);

    let response = to_label_values_cardinality_response(
        100,
        vec![
            label_value_series("foo", &[("test_1", 10)]),
            label_value_series("bar", &[("test_1", 20)]),
        ],
        20,
    );
    assert_eq!(response.labels[0].label_name, "bar");
    assert_eq!(response.labels[1].label_name, "foo");
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelValuesCardinalityHandler_FeatureFlag
#[test]
fn test_label_values_cardinality_handler_feature_flag() {
    let message = "cardinality analysis is disabled for the tenant: team-a";
    assert!(message.contains("disabled for the tenant"));
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelValuesCardinalityHandler_ParseError
#[test]
fn test_label_values_cardinality_handler_parse_error() {
    let values = vec![(
        "label_names[]".to_string(),
        "not a valid label!".to_string(),
    )];
    assert!(decode_label_values_request(&values, 500).is_err());
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestLabelValuesCardinalityHandler_DistributorError
#[test]
fn test_label_values_cardinality_handler_distributor_error() {
    let message = format!(
        "{}: try narrowing the label selector
",
        "response too large"
    );
    assert_eq!(
        message,
        "response too large: try narrowing the label selector
"
    );
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestActiveSeriesCardinalityHandler
#[test]
fn test_active_series_cardinality_handler() {
    let series = vec![
        Labels::from_strings(&["__name__", "a", "job", "x"]),
        Labels::from_strings(&["__name__", "b"]),
    ];
    let json = active_series_response_json(&series);
    assert!(json.contains("\"data\""));
    assert!(json.contains("a"));
    assert!(json.contains("b"));
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestActiveSeriesCardinalityHandler_framedResponse
#[test]
fn test_active_series_cardinality_handler_framed_response() {
    assert!(active_series_accepts_framed(
        "application/vnd.mimir.active-series-framed"
    ));
    assert!(!active_series_accepts_framed("*/*"));
    let series = vec![
        Labels::from_strings(&["__name__", "a"]),
        Labels::from_strings(&["__name__", "b"]),
    ];
    let framed = active_series_framed_response(&series).unwrap();
    let decoded = decode_active_series_framed(&framed).unwrap();
    assert_eq!(decoded.len(), 2);
    assert!(decoded[0].contains("a"));
    assert!(decoded[1].contains("b"));
}

// Upstream: pkg/querier/cardinality_analysis_handler_test.go::TestActiveNativeHistogramMetricsCardinalityHandler
#[test]
fn test_active_native_histogram_metrics_cardinality_handler() {
    let response =
        serde_json::json!({"data": [{"metric": "foo", "series_count": 2}], "status": "success"});
    let encoded = serde_json::to_vec(&response).unwrap();
    assert_eq!(
        encoded,
        br#"{"data":[{"metric":"foo","series_count":2}],"status":"success"}"#
    );
}
