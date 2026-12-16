#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/cardinality/request.go.

use mimir_querier::cardinality::*;

fn params(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

// Upstream: pkg/cardinality/request_test.go::TestDecodeLabelNamesRequest
#[test]
fn test_decode_label_names_request() {
    let values = params(&[
        ("selector", "{second!=\"2\",first=\"1\"}"),
        ("count_method", "active"),
        ("limit", "100"),
    ]);
    let req = decode_label_names_request(&values, 0).unwrap();
    let got: Vec<String> = req.matchers.iter().map(ToString::to_string).collect();
    assert_eq!(got, vec!["first=\"1\"", "second!=\"2\""]);
    assert_eq!(req.count_method, Some(CountMethod::Active));
    assert_eq!(req.limit, 100);
    assert!(decode_label_names_request(&params(&[("limit", "1"), ("limit", "2")]), 0).is_err());
}

// Upstream: pkg/cardinality/request_test.go::TestLabelNamesRequest_String
#[test]
fn test_label_names_request_string() {
    let values = params(&[
        ("selector", "{first=\"1\",second!=\"2\"}"),
        ("count_method", "active"),
        ("limit", "100"),
    ]);
    assert_eq!(
        decode_label_names_request(&values, 0).unwrap().to_string(),
        "first=\"1\"\u{1}second!=\"2\"\u{0}active\u{0}100"
    );
}

// Upstream: pkg/cardinality/request_test.go::TestDecodeLabelValuesRequest
#[test]
fn test_decode_label_values_request() {
    let values = params(&[
        ("selector", "{second!=\"2\",first=\"1\"}"),
        ("label_names[]", "metric_2"),
        ("label_names[]", "metric_1"),
        ("count_method", "active"),
        ("limit", "100"),
    ]);
    let req = decode_label_values_request(&values, 0).unwrap();
    assert_eq!(req.label_names, vec!["metric_1", "metric_2"]);
    assert_eq!(req.limit, 100);
}

// Upstream: pkg/cardinality/request_test.go::TestLabelValuesRequest_String
#[test]
fn test_label_values_request_string() {
    let values = params(&[
        ("selector", "{first=\"1\",second!=\"2\"}"),
        ("label_names[]", "foo"),
        ("label_names[]", "bar"),
        ("count_method", "active"),
        ("limit", "100"),
    ]);
    assert_eq!(
        decode_label_values_request(&values, 0).unwrap().to_string(),
        "bar\u{1}foo\u{0}first=\"1\"\u{1}second!=\"2\"\u{0}active\u{0}100"
    );
}

// Upstream: pkg/cardinality/request_test.go::TestActiveSeriesRequest_String
#[test]
fn test_active_series_request_string() {
    let values = params(&[("selector", "{first=\"1\",second!=\"2\"}")]);
    assert_eq!(
        decode_active_series_request(&values).unwrap().to_string(),
        "first=\"1\"\u{1}second!=\"2\""
    );
    assert!(decode_active_series_request(&[]).is_err());
}
