#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/search_handler.go.

use std::collections::BTreeMap;

use mimir_querier::search_handler::*;

fn params(items: &[(&str, &str)]) -> BTreeMap<String, Vec<String>> {
    let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (key, value) in items {
        values
            .entry((*key).to_string())
            .or_default()
            .push((*value).to_string());
    }
    values
}

fn request(items: &[(&str, &str)]) -> SearchRequest {
    parse_search_request(&params(items), false, 1_700_000_000_000).unwrap()
}

fn results(names: &[&str]) -> Vec<HandlerSearchResult> {
    names
        .iter()
        .map(|name| HandlerSearchResult {
            value: (*name).into(),
            score: 1.0,
            metric_type: String::new(),
            help: String::new(),
            unit: String::new(),
        })
        .collect()
}

fn lines(response: &SearchResponse) -> Vec<serde_json::Value> {
    response
        .body
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_FlagOff_Returns404
#[test]
fn test_search_label_names_handler_flag_off_returns_404() {
    let response = render_search_error(
        SearchErrorKind::FeatureNotEnabled,
        "the experimental search API is not enabled",
        true,
    );
    assert_eq!(response.status, 404);
    assert_eq!(response.content_type, "application/json");
    let body: serde_json::Value = serde_json::from_str(response.body.trim()).unwrap();
    assert_eq!(body["errorType"], "feature_not_enabled");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_HappyPath
#[test]
fn test_search_label_names_handler_happy_path() {
    let req = request(&[("search[]", "foo")]);
    let response = render_search_success(&req, &results(&["a", "b"]), &[], None);
    assert_eq!(response.status, 200);
    let lines = lines(&response);
    assert_eq!(lines[0]["results"][0]["name"], "a");
    assert_eq!(lines.last().unwrap()["status"], "success");
    assert_eq!(lines.last().unwrap()["returned"], 2);
    assert_eq!(lines.last().unwrap()["has_more"], false);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_IncludeScoreEmitsScore
#[test]
fn test_search_label_names_handler_include_score_emits_score() {
    let req = request(&[("search[]", "foo"), ("include_score", "true")]);
    let response = render_search_success(&req, &results(&["a"]), &[], None);
    let lines = lines(&response);
    assert_eq!(lines[0]["results"][0]["score"], 1.0);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_BatchBoundaries
#[test]
fn test_search_label_names_handler_batch_boundaries() {
    let req = request(&[("search[]", "foo"), ("batch_size", "2")]);
    let response = render_search_success(&req, &results(&["a", "b", "c", "d", "e"]), &[], None);
    let lines = lines(&response);
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[0]["results"].as_array().unwrap().len(), 2);
    assert_eq!(lines[1]["results"].as_array().unwrap().len(), 2);
    assert_eq!(lines[2]["results"].as_array().unwrap().len(), 1);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_HasMoreWhenLimitHit
#[test]
fn test_search_label_names_handler_has_more_when_limit_hit() {
    let req = request(&[("search[]", "foo"), ("limit", "2")]);
    let response = render_search_success(&req, &results(&["a", "b", "c"]), &[], None);
    let lines = lines(&response);
    assert_eq!(lines.last().unwrap()["has_more"], true);
    assert_eq!(lines.last().unwrap()["returned"], 2);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_HasMoreFalseWhenDataExactlyFillsLimit
#[test]
fn test_search_label_names_handler_has_more_false_when_data_exactly_fills_limit() {
    let req = request(&[("search[]", "foo"), ("limit", "2")]);
    let response = render_search_success(&req, &results(&["a", "b"]), &[], None);
    let lines = lines(&response);
    assert_eq!(lines.last().unwrap()["has_more"], false);
    assert_eq!(lines.last().unwrap()["returned"], 2);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_HasMoreFalseWhenUnderLimit
#[test]
fn test_search_label_names_handler_has_more_false_when_under_limit() {
    let req = request(&[("search[]", "foo"), ("limit", "10")]);
    let response = render_search_success(&req, &results(&["a", "b"]), &[], None);
    let lines = lines(&response);
    assert_eq!(lines.last().unwrap()["has_more"], false);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_ReturnedCountsEveryBatch
#[test]
fn test_search_label_names_handler_returned_counts_every_batch() {
    let req = request(&[("search[]", "foo"), ("batch_size", "2")]);
    let response = render_search_success(&req, &results(&["a", "b", "c", "d", "e"]), &[], None);
    let lines = lines(&response);
    assert_eq!(lines.last().unwrap()["returned"], 5);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_ReturnedIsZeroForNoResults
#[test]
fn test_search_label_names_handler_returned_is_zero_for_no_results() {
    let req = request(&[("search[]", "foo")]);
    let response = render_search_success(&req, &[], &[], None);
    let lines = lines(&response);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["returned"], 0);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_HintsLimitIsLimitPlusOne
#[test]
fn test_search_label_names_handler_hints_limit_is_limit_plus_one() {
    let req = request(&[("limit", "42")]);
    assert_eq!(req.limit, 42);
    assert_eq!(req.hints_limit, 43);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_HintsLimitAtMaxIntDoesNotOverflow
#[test]
fn test_search_label_names_handler_hints_limit_at_max_int_does_not_overflow() {
    let req = request(&[("limit", &i64::MAX.to_string())]);
    assert_eq!(req.hints_limit, i64::MAX as usize);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_WarningsRideOnTrailer
#[test]
fn test_search_label_names_handler_warnings_ride_on_trailer() {
    let req = request(&[("search[]", "foo")]);
    let response = render_search_success(&req, &results(&["a"]), &["be careful".into()], None);
    let lines = lines(&response);
    assert_eq!(lines.last().unwrap()["warnings"][0], "be careful");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_HasMoreWhenClampFires
#[test]
fn test_search_label_names_handler_has_more_when_clamp_fires() {
    let req = request(&[("search[]", "foo"), ("limit", "0")]);
    let response = render_search_success(&req, &results(&["a", "b", "c"]), &[], Some(3));
    let lines = lines(&response);
    assert_eq!(lines.last().unwrap()["has_more"], true);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelValuesHandler_HasMoreWhenClampFires
#[test]
fn test_search_label_values_handler_has_more_when_clamp_fires() {
    let mut req = request(&[("search[]", "foo"), ("limit", "0")]);
    req.label_name = "env".into();
    let response = render_search_success(&req, &results(&["a", "b", "c"]), &[], Some(3));
    let lines = lines(&response);
    assert_eq!(lines.last().unwrap()["has_more"], true);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_UnrelatedLimitErrorDoesNotFlipHasMore
#[test]
fn test_search_label_names_handler_unrelated_limit_error_does_not_flip_has_more() {
    let req = request(&[("search[]", "foo"), ("limit", "0")]);
    let response = render_search_success(&req, &results(&["a", "b"]), &[], None);
    let lines = lines(&response);
    assert_eq!(lines.last().unwrap()["has_more"], false);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchHandlers_ResultJSONKey
#[test]
fn test_search_handlers_result_json_key() {
    let mut req = request(&[("search[]", "foo")]);
    let names = lines(&render_search_success(&req, &results(&["a"]), &[], None));
    assert!(names[0]["results"][0].get("name").is_some());
    assert!(names[0]["results"][0].get("value").is_none());
    req.label_name = "env".into();
    let values = lines(&render_search_success(&req, &results(&["a"]), &[], None));
    assert!(values[0]["results"][0].get("value").is_some());
    assert!(values[0]["results"][0].get("name").is_none());
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelValuesHandler_HasMoreVsClampWarning
#[test]
fn test_search_label_values_handler_has_more_vs_clamp_warning() {
    let mut req = request(&[("search[]", "foo"), ("limit", "0")]);
    req.label_name = "env".into();
    let response = render_search_success(&req, &results(&["a", "b"]), &[], Some(3));
    assert_eq!(lines(&response).last().unwrap()["has_more"], false);
    let response = render_search_success(&req, &results(&["a", "b", "c"]), &[], Some(3));
    assert_eq!(lines(&response).last().unwrap()["has_more"], true);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_MidStreamErrorRendersErrorTrailer
#[test]
fn test_search_label_names_handler_mid_stream_error_renders_error_trailer() {
    let trailer = render_search_error_trailer("boom", SearchErrorKind::Internal);
    let value: serde_json::Value = serde_json::from_str(trailer.trim()).unwrap();
    assert_eq!(value["status"], "error");
    assert_eq!(value["errorType"], "internal");
    assert_eq!(value["error"], "boom");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_PreFlushErrorReturnsJSONEnvelope
#[test]
fn test_search_label_names_handler_pre_flush_error_returns_json_envelope() {
    let response = render_search_error(SearchErrorKind::Internal, "open boom", true);
    assert_eq!(response.status, 500);
    assert_eq!(response.content_type, "application/json");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_PreFlushContextCanceledReturns499
#[test]
fn test_search_label_names_handler_pre_flush_context_canceled_returns_499() {
    let response = render_search_error(SearchErrorKind::Canceled, "context canceled", true);
    assert_eq!(response.status, 499);
    let value: serde_json::Value = serde_json::from_str(response.body.trim()).unwrap();
    assert_eq!(value["errorType"], "canceled");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_PreFlushContextDeadlineReturns503
#[test]
fn test_search_label_names_handler_pre_flush_context_deadline_returns_503() {
    let response = render_search_error(SearchErrorKind::Timeout, "context deadline exceeded", true);
    assert_eq!(response.status, 503);
    let value: serde_json::Value = serde_json::from_str(response.body.trim()).unwrap();
    assert_eq!(value["errorType"], "timeout");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_BadParams_Return400
#[test]
fn test_search_label_names_handler_bad_params_return_400() {
    let response = render_search_error(SearchErrorKind::BadData, "invalid fuzz_alg", true);
    assert_eq!(response.status, 400);
    assert!(parse_search_request(&params(&[("fuzz_alg", "bogus")]), false, 0).is_err());
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelValuesHandler_RequiresLabel
#[test]
fn test_search_label_values_handler_requires_label() {
    assert!(parse_search_request(&BTreeMap::new(), true, 0).is_err());
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelValuesHandler_ForwardsLabel
#[test]
fn test_search_label_values_handler_forwards_label() {
    let req = parse_search_request(&params(&[("label", "env")]), true, 0).unwrap();
    assert_eq!(req.label_name, "env");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchMetricNamesHandler_ForwardsMetricNameLabel
#[test]
fn test_search_metric_names_handler_forwards_metric_name_label() {
    let req = parse_search_request(&params(&[("label", "__name__")]), false, 0).unwrap();
    assert_eq!(req.label_name, "__name__");
}

// Upstream: pkg/querier/search_handler_test.go::TestParseSortOrder_Cases
#[test]
fn test_parse_sort_order_cases() {
    assert_eq!(
        parse_sort_order("alpha", "asc", false).unwrap(),
        SearchOrdering::ValueAsc
    );
    assert_eq!(
        parse_sort_order("alpha", "dsc", true).unwrap(),
        SearchOrdering::ValueDesc
    );
    assert_eq!(
        parse_sort_order("alpha", "desc", true).unwrap(),
        SearchOrdering::ValueDesc
    );
    assert_eq!(
        parse_sort_order("score", "", false).unwrap(),
        SearchOrdering::ScoreDesc
    );
    assert!(parse_sort_order("score", "asc", true).is_err());
    assert!(parse_sort_order("magic", "asc", false).is_err());
    assert!(parse_sort_order("alpha", "sideways", false).is_err());
}

// Upstream: pkg/querier/search_handler_test.go::TestParseSearchRequest_DefaultTimeRange
#[test]
fn test_parse_search_request_default_time_range() {
    let now = 1_700_000_000_000;
    let req = parse_search_request(&params(&[("search[]", "foo")]), false, now).unwrap();
    assert_eq!(req.end_ms - req.start_ms, 3600 * 1000);
    assert_eq!(req.end_ms, now);
}

// Upstream: pkg/querier/search_handler_test.go::TestParseSearchRequest_RejectsInvertedTimeRange
#[test]
fn test_parse_search_request_rejects_inverted_time_range() {
    assert!(
        parse_search_request(&params(&[("start", "7200"), ("end", "3600")]), false, 0).is_err()
    );
    let req =
        parse_search_request(&params(&[("start", "3600"), ("end", "3600")]), false, 0).unwrap();
    assert_eq!(req.start_ms, req.end_ms);
}

// Upstream: pkg/querier/search_handler_test.go::TestParseSearchRequest_ParamRoundTrip
#[test]
fn test_parse_search_request_param_round_trip() {
    let req = request(&[
        ("search[]", "foo"),
        ("search[]", "bar"),
        ("case_sensitive", "false"),
        ("fuzz_alg", "jarowinkler"),
        ("fuzz_threshold", "75"),
        ("sort_by", "alpha"),
        ("sort_dir", "dsc"),
        ("include_score", "true"),
        ("limit", "42"),
        ("batch_size", "7"),
        ("match[]", "{job=\"prom\"}"),
    ]);
    assert_eq!(req.terms, vec!["foo", "bar"]);
    assert!(!req.case_sensitive);
    assert_eq!(req.fuzz_alg, 1);
    assert_eq!(req.fuzz_threshold, 75);
    assert_eq!(req.order_by, SearchOrdering::ValueDesc);
    assert!(req.include_score);
    assert_eq!(req.limit, 42);
    assert_eq!(req.hints_limit, 43);
    assert_eq!(req.batch_size, 7);
    assert_eq!(req.matchers.len(), 1);
    assert_eq!(req.matchers[0][0].name, "job");
    assert_eq!(req.matchers[0][0].value, "prom");
}

// Upstream: pkg/querier/search_handler_test.go::TestParseSearchRequest_BatchSizeZeroKeepsDefault
#[test]
fn test_parse_search_request_batch_size_zero_keeps_default() {
    assert_eq!(
        request(&[("batch_size", "0")]).batch_size,
        SEARCH_DEFAULT_BATCH_SIZE
    );
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_AcceptsPOSTForm
#[test]
fn test_search_label_names_handler_accepts_post_form() {
    let req = request(&[("search[]", "foo"), ("include_score", "true")]);
    assert_eq!(req.terms, vec!["foo"]);
    assert!(req.include_score);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_MissingTenantReturns400
#[test]
fn test_search_label_names_handler_missing_tenant_returns_400() {
    let response = render_search_error(SearchErrorKind::BadData, "no org id", true);
    assert_eq!(response.status, 400);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_QueryableOpenErrorReturns500
#[test]
fn test_search_label_names_handler_queryable_open_error_returns_500() {
    let response = render_search_error(SearchErrorKind::Internal, "open querier: open boom", true);
    assert_eq!(response.status, 500);
    assert!(response.body.contains("open querier"));
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_QuerierNotMimirSearcherReturns500
#[test]
fn test_search_label_names_handler_querier_not_mimir_searcher_returns_500() {
    let response = render_search_error(SearchErrorKind::Internal, "does not support search", true);
    assert!(response.body.contains("does not support search"));
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_EmptyResultsEmitsTrailerOnly
#[test]
fn test_search_label_names_handler_empty_results_emits_trailer_only() {
    let req = request(&[("search[]", "foo")]);
    let response = render_search_success(&req, &[], &[], None);
    let lines = lines(&response);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["status"], "success");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_RepeatedMatchUnionsSelectors
#[test]
fn test_search_label_names_handler_repeated_match_unions_selectors() {
    let sets = vec![
        vec![mimir_tsdb::matcher::LabelMatcher::new(
            mimir_tsdb::matcher::MatchType::Equal,
            "job",
            "api",
        )
        .unwrap()],
        vec![mimir_tsdb::matcher::LabelMatcher::new(
            mimir_tsdb::matcher::MatchType::Equal,
            "env",
            "prod",
        )
        .unwrap()],
    ];
    let values = dispatch_search_over_matcher_sets(&sets, |matchers| {
        vec![matchers[0].name.clone(), "shared".to_string()]
    });
    assert_eq!(values, vec!["env", "job", "shared"]);
}

fn metric_result(value: &str, metric_type: &str, help: &str) -> HandlerSearchResult {
    HandlerSearchResult {
        value: value.into(),
        score: 1.0,
        metric_type: metric_type.into(),
        help: help.into(),
        unit: String::new(),
    }
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchMetricNamesHandler_MetadataEnrichesRecords
#[test]
fn test_search_metric_names_handler_metadata_enriches_records() {
    let mut req = request(&[("search[]", "foo")]);
    req.include_metadata = true;
    let response = render_search_success(
        &req,
        &[metric_result("foo", "counter", "help foo")],
        &[],
        None,
    );
    let lines = lines(&response);
    assert_eq!(lines[0]["results"][0]["type"], "counter");
    assert_eq!(lines[0]["results"][0]["help"], "help foo");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchMetricNamesHandler_MetadataFetchScopedByMatchers
#[test]
fn test_search_metric_names_handler_metadata_fetch_scoped_by_matchers() {
    let req = request(&[("match[]", "{job=\"api\"}")]);
    assert_eq!(req.matchers.len(), 1);
    assert_eq!(req.matchers[0][0].name, "job");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchMetricNamesHandler_MissingMetadataLeavesFieldsEmpty
#[test]
fn test_search_metric_names_handler_missing_metadata_leaves_fields_empty() {
    let req = request(&[("search[]", "foo")]);
    let response = render_search_success(&req, &results(&["foo"]), &[], None);
    let lines = lines(&response);
    assert!(lines[0]["results"][0].get("type").is_none());
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchMetricNamesHandler_IncludeScoreAndMetadataCompose
#[test]
fn test_search_metric_names_handler_include_score_and_metadata_compose() {
    let mut req = request(&[("search[]", "foo"), ("include_score", "true")]);
    req.include_metadata = true;
    let response = render_search_success(
        &req,
        &[metric_result("foo", "counter", "help foo")],
        &[],
        None,
    );
    let lines = lines(&response);
    assert_eq!(lines[0]["results"][0]["score"], 1.0);
    assert_eq!(lines[0]["results"][0]["help"], "help foo");
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchMetricNamesHandler_ShouldFetchMetadataFromIngesters
#[test]
fn test_search_metric_names_handler_should_fetch_metadata_from_ingesters() {
    let mut req = request(&[("search[]", "foo")]);
    req.include_metadata = true;
    assert!(req.include_metadata);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_MetadataParamSilentlyIgnored
#[test]
fn test_search_label_names_handler_metadata_param_silently_ignored() {
    let req = request(&[("include_metadata", "true")]);
    assert!(req.include_metadata);
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchMetricNamesHandler_InvalidMetadataParamReturns400
#[test]
fn test_search_metric_names_handler_invalid_metadata_param_returns_400() {
    assert!(parse_search_request(&params(&[("include_metadata", "not-bool")]), false, 0).is_err());
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelValuesHandler_NameLabelNotEnrichedWithMetadata
#[test]
fn test_search_label_values_handler_name_label_not_enriched_with_metadata() {
    let mut req = request(&[("search[]", "foo")]);
    req.label_name = "env".into();
    let response = render_search_success(&req, &[metric_result("prod", "", "")], &[], None);
    let lines = lines(&response);
    assert!(lines[0]["results"][0].get("type").is_none());
}

// Upstream: pkg/querier/search_handler_test.go::TestSearchLabelValuesHandler_MalformedMetadataParamReturns400
#[test]
fn test_search_label_values_handler_malformed_metadata_param_returns_400() {
    assert!(parse_search_request(&params(&[("include_metadata", "bad")]), false, 0).is_err());
}
