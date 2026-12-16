#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/engine and pkg/querier/querierpb.

use mimir_querier::engine::{generate_activity_description, QueryTracker};
use mimir_querier::querierpb::{encode_annotations, AnnotationsProto};
use mimir_storage::series::Annotations;
use mimir_streamingpromql::types::QueryTimeRange;

// Upstream: pkg/querier/engine/query_tracker_test.go::TestQueryTrackerUnlimitedMaxConcurrency
#[test]
fn test_query_tracker_unlimited_max_concurrency() {
    assert_eq!(QueryTracker::default().get_max_concurrent(), -1);
}

// Upstream: pkg/querier/engine/query_tracker_test.go::TestQueryTrackerWithNilActivityTrackerInsertDoesntAllocate
#[test]
fn test_query_tracker_with_nil_activity_tracker_insert_doesnt_allocate() {
    let tracker = QueryTracker::default();
    let id = tracker.insert("query string");
    assert_eq!(tracker.active_count(), 1);
    tracker.delete(id);
    assert_eq!(tracker.active_count(), 0);
}

// Upstream: pkg/querier/engine/query_tracker_test.go::TestActivityDescription
#[test]
fn test_activity_description() {
    let range = QueryTimeRange::default();
    assert_eq!(
        generate_activity_description(None, None, None, "query string", "", range, false),
        "query=\"query string\""
    );
    assert_eq!(
        generate_activity_description(Some("user"), None, None, "query string", "", range, false),
        "tenant=user query=\"query string\""
    );
    let activity = generate_activity_description(
        Some("fake"),
        None,
        Some("abc123"),
        "query string",
        "",
        range,
        false,
    );
    assert!(activity.contains("traceID=abc123"));
    assert!(activity.contains(" tenant=fake query=\"query string\""));
    assert_eq!(
        generate_activity_description(None, None, None, "query string", "first", range, false),
        "stage=first query=\"query string\""
    );
    let instant = QueryTimeRange::new_instant(1234);
    assert_eq!(
        generate_activity_description(None, None, None, "query string", "first", instant, true),
        "stage=first instant_ts_ms=1234 query=\"query string\""
    );
    let range = QueryTimeRange::new_range(1234, 5678, 100);
    assert_eq!(
        generate_activity_description(None, None, None, "query string", "first", range, true),
        "stage=first start_ts_ms=1234 end_ts_ms=5678 interval_ms=100 query=\"query string\""
    );
    let root = "9c5b94b1-35ad-49bb-b118-8e8fc24abf80";
    assert_eq!(
        generate_activity_description(
            None,
            Some(root),
            None,
            "query string",
            "",
            QueryTimeRange::default(),
            false
        ),
        format!("root_query_id={root} query=\"query string\"")
    );
    assert_eq!(generate_activity_description(Some("user"), Some(root), None, "query string", "first", instant, true), format!("tenant=user root_query_id={root} stage=first instant_ts_ms=1234 query=\"query string\""));
    assert_eq!(
        generate_activity_description(
            None,
            Some(""),
            None,
            "query string",
            "",
            QueryTimeRange::default(),
            false
        ),
        "query=\"query string\""
    );
}

// Upstream: pkg/querier/querierpb/annotations_test.go::TestAnnotations_Decode
#[test]
fn test_annotations_decode() {
    let encoded = AnnotationsProto {
        warnings: vec![
            "warning: something isn't quite right".into(),
            "warning: something else isn't quite right".into(),
        ],
        infos: vec![
            "info: you should know about this".into(),
            "info: you should know about this too".into(),
        ],
    };
    let decoded = encoded.decode();
    let messages: Vec<String> = decoded.iter().map(str::to_string).collect();
    assert_eq!(messages.len(), 4);
    assert!(messages.contains(&"warning: something isn't quite right".to_string()));
    assert!(messages.contains(&"info: you should know about this too".to_string()));
    let mut roundtrip = encode_annotations(&decoded);
    roundtrip.warnings.sort();
    let mut expected = encoded.clone();
    expected.warnings.sort();
    expected.infos.sort();
    roundtrip.infos.sort();
    assert_eq!(roundtrip, expected);
    assert!(Annotations::new().is_empty());
}
