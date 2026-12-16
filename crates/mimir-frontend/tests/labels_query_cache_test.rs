#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/labels_query_cache_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::labels_query_cache::*;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

#[test]
fn shared_keys_use_go_quoting_for_matcher_names_and_values() {
    let selector = r#"{"label.name"="\x07\x1f"}"#;
    let request = LabelValuesCacheKeyRequest {
        is_label_values: false,
        start_ms: 0,
        end_ms: 0,
        label_name: String::new(),
        matchers: vec![selector.into()],
        limit: 0,
    };
    assert_eq!(
        request.cache_key().unwrap().key,
        "0\0\x30\0{\"label.name\"=\"\\a\\x1f\"}"
    );
    let request =
        mimir_frontend::querymiddleware::cardinality_query_cache::CardinalityRequestParams {
            selector: selector.into(),
            ..Default::default()
        };
    assert_eq!(request.active_series_key(), r#""label.name"="\a\x1f""#);
}

fn parse_time(input: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(input)
        .map(|time| time.timestamp_millis())
        .unwrap_or(0)
}

fn matcher(match_type: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value).unwrap_or_else(|_| panic!("invalid matcher"))
}

#[test]
// Upstream: pkg/frontend/querymiddleware/labels_query_cache_test.go::TestGenerateLabelsQueryRequestCacheKey
fn test_generate_labels_query_request_cache_key() {
    let start = parse_time("2023-07-05T00:00:00Z");
    let end = parse_time("2023-07-05T06:00:00Z");
    assert_eq!(
        generate_labels_query_request_cache_key(start, end, "", &[], 0),
        format!("{start}\0{end}\0")
    );

    let unaligned_start = parse_time("2023-07-05T01:23:00Z");
    let unaligned_end = parse_time("2023-07-05T06:23:00Z");
    assert_eq!(
        generate_labels_query_request_cache_key(unaligned_start, unaligned_end, "", &[], 0),
        format!("{start}\0{}\0", parse_time("2023-07-05T08:00:00Z"))
    );

    let sets = vec![vec![
        matcher(MatchType::Equal, "first", "1"),
        matcher(MatchType::NotEqual, "second", "2"),
    ]];
    assert_eq!(
        generate_labels_query_request_cache_key(start, end, "", &sets, 0),
        format!("{start}\0{end}\0{{first=\"1\",second!=\"2\"}}")
    );
    assert_eq!(
        generate_labels_query_request_cache_key(start, end, "test", &sets, 10),
        format!("{start}\0{end}\0test\0{{first=\"1\",second!=\"2\"}}\010")
    );
}

#[test]
// Upstream: pkg/frontend/querymiddleware/labels_query_cache_test.go::TestParseRequestMatchersParam
fn test_parse_request_matchers_param() {
    let actual =
        parse_request_matchers_param(&[r#"{second!="2",first="1"}"#.to_string()], "match[]")
            .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(
        actual,
        vec![vec![
            matcher(MatchType::Equal, "first", "1"),
            matcher(MatchType::NotEqual, "second", "2"),
        ]]
    );

    let actual = parse_request_matchers_param(
        &[
            r#"{second!="2",first="1"}"#.to_string(),
            r#"{first="1",second!="2",third="3"}"#.to_string(),
        ],
        "match[]",
    )
    .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(actual.len(), 2);
    assert_eq!(actual[0].len(), 2);
    assert_eq!(actual[1].len(), 3);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/labels_query_cache_test.go::TestDefaultCacheKeyGenerator_LabelValuesCacheKey
fn test_default_cache_key_generator_label_values_cache_key() {
    let req = LabelValuesCacheKeyRequest {
        is_label_values: false,
        start_ms: MIN_TIME_MS,
        end_ms: MAX_TIME_MS,
        label_name: String::new(),
        matchers: vec![],
        limit: 0,
    };
    let key = req.cache_key().unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(key.prefix, LABEL_NAMES_QUERY_CACHE_PREFIX);
    assert_eq!(key.key, format!("{MIN_TIME_MS}\0{MAX_TIME_MS}\0"));

    let req = LabelValuesCacheKeyRequest {
        is_label_values: true,
        start_ms: parse_time("2023-07-05T01:00:00Z"),
        end_ms: parse_time("2023-07-05T08:00:00Z"),
        label_name: "test".to_string(),
        matchers: vec![
            r#"{job="test_1"}"#.to_string(),
            r#"{job!="test_2"}"#.to_string(),
        ],
        limit: 0,
    };
    let key = req.cache_key().unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(key.prefix, LABEL_VALUES_QUERY_CACHE_PREFIX);
    assert_eq!(
        key.key,
        "1688515200000\u{0}1688544000000\u{0}test\u{0}{job!=\"test_2\"},{job=\"test_1\"}"
    );
}

#[test]
// Upstream: pkg/frontend/querymiddleware/labels_query_cache_test.go::TestLabelsQueryCache_RoundTrip
fn test_labels_query_cache_round_trip() {
    let key = "1688515200000\u{0}1688544000000\u{0}{job!=\"test_2\"},{job=\"test_1\"}";
    let expected = format!("user-1:{key}");
    let key = mimir_frontend::querymiddleware::results_cache::CacheKey {
        key: key.to_string(),
        prefix: LABEL_NAMES_QUERY_CACHE_PREFIX.to_string(),
    };
    let (cache_key, hashed) =
        mimir_frontend::querymiddleware::generic_query_cache::generate_generic_query_request_cache_key(
            &["user-1".to_string()],
            &key,
        );
    assert_eq!(cache_key, expected);
    assert_eq!(
        hashed,
        format!(
            "ln:{}",
            mimir_frontend::querymiddleware::results_cache::hash_cache_key(&expected)
        )
    );

    let response = mimir_frontend::querymiddleware::generic_query_cache::HttpResponse {
        status_code: 200,
        headers: vec![],
        body: b"{}".to_vec(),
    };
    assert!(
        mimir_frontend::querymiddleware::generic_query_cache::is_generic_query_response_cacheable(
            &response
        )
    );
    let response = mimir_frontend::querymiddleware::generic_query_cache::HttpResponse {
        status_code: 500,
        ..Default::default()
    };
    assert!(
        !mimir_frontend::querymiddleware::generic_query_cache::is_generic_query_response_cacheable(
            &response
        )
    );

    let _ = Duration::from_secs(60);
}
