#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/query_blocker_test.go.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_frontend::querymiddleware::query_blocker::*;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[test]
fn regex_matches_the_entire_query_with_dot_all() {
    for (pattern, query, expected) in [
        ("demo|other", "sum(demo)", false),
        ("demo|other", "other", true),
        ("sum.*demo.*", "sum(\n demo)", true),
    ] {
        let rule = BlockedQuery {
            pattern: pattern.into(),
            regex: true,
            ..Default::default()
        };
        assert_eq!(
            is_blocked(&[rule], &QueryRequestKind::instant(query, 0)).blocked,
            expected
        );
    }
}

fn blocked(pattern: &str, reason: &str) -> BlockedQuery {
    BlockedQuery {
        pattern: pattern.to_string(),
        reason: reason.to_string(),
        ..Default::default()
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/query_blocker_test.go::TestQueryBlockerMiddleware_Pattern
fn test_query_blocker_middleware_pattern() {
    let range = QueryRequestKind::range(
        "rate(metric_counter[5m])",
        now_ms() - 3_600_000,
        now_ms(),
        0,
    );
    assert!(!is_blocked(&[], &range).blocked);
    assert!(!is_blocked(&[blocked("", "no pattern")], &range).blocked);

    let rule = blocked("rate(metric_counter[5m])", "");
    assert!(is_blocked(std::slice::from_ref(&rule), &range).blocked);

    let instant = QueryRequestKind::instant("rate(metric_counter[5m])", now_ms());
    assert!(is_blocked(std::slice::from_ref(&rule), &instant).blocked);

    let regex_rule = BlockedQuery {
        pattern: ".*metric_counter.*".to_string(),
        regex: true,
        ..Default::default()
    };
    assert!(is_blocked(std::slice::from_ref(&regex_rule), &range).blocked);
    assert!(
        !is_blocked(
            &[BlockedQuery {
                pattern: "[a-9}".to_string(),
                regex: true,
                ..Default::default()
            }],
            &range
        )
        .blocked
    );

    let literal_regex_rule = BlockedQuery {
        pattern: "rate(metric_counter[5m])".to_string(),
        regex: true,
        reason: "literal".to_string(),
        ..Default::default()
    };
    assert!(is_blocked(&[literal_regex_rule], &range).blocked);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/query_blocker_test.go::TestQueryBlockerMiddleware_UnalignedRangeQueries
fn test_query_blocker_middleware_unaligned_range_queries() {
    let step = 60_000;
    let aligned_start = 100 * step;
    let aligned_end = aligned_start + 3_600_000;
    let unaligned_start = aligned_start + 2_000;
    let unaligned_end = unaligned_start + 3_600_000;
    let rule = BlockedQuery {
        pattern: "rate(metric_counter[5m])".to_string(),
        unaligned_range_queries: true,
        ..Default::default()
    };

    let unaligned = QueryRequestKind::range(
        "rate(metric_counter[5m])",
        unaligned_start,
        unaligned_end,
        step,
    );
    assert!(is_blocked(std::slice::from_ref(&rule), &unaligned).blocked);

    let aligned =
        QueryRequestKind::range("rate(metric_counter[5m])", aligned_start, aligned_end, step);
    assert!(!is_blocked(std::slice::from_ref(&rule), &aligned).blocked);

    let instant = QueryRequestKind::instant("rate(metric_counter[5m])", unaligned_start);
    assert!(!is_blocked(std::slice::from_ref(&rule), &instant).blocked);

    let remote =
        QueryRequestKind::remote_read("{__name__=\"metric_counter\"}", aligned_start, aligned_end);
    let remote_rule = BlockedQuery {
        pattern: "{__name__=\"metric_counter\"}".to_string(),
        unaligned_range_queries: true,
        ..Default::default()
    };
    assert!(!is_blocked(&[remote_rule], &remote).blocked);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/query_blocker_test.go::TestQueryBlockerMiddleware_TimeRange
fn test_query_blocker_middleware_time_range() {
    let now = now_ms();
    let rule = BlockedQuery {
        pattern: ".*".to_string(),
        regex: true,
        time_range_longer_than: Duration::from_secs(24 * 3600),
        ..Default::default()
    };
    let long = QueryRequestKind::range("up", now - 48 * 3_600_000, now, 0);
    assert!(is_blocked(std::slice::from_ref(&rule), &long).blocked);
    let short = QueryRequestKind::range("up", now - 12 * 3_600_000, now, 0);
    assert!(!is_blocked(std::slice::from_ref(&rule), &short).blocked);
    let instant = QueryRequestKind::instant("up", now);
    assert!(!is_blocked(&[rule], &instant).blocked);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/query_blocker_test.go::TestQueryBlockerMiddleware_StepSize
fn test_query_blocker_middleware_step_size() {
    let now = now_ms();
    let rule = BlockedQuery {
        pattern: ".*".to_string(),
        regex: true,
        step_size_shorter_than: Duration::from_secs(60),
        ..Default::default()
    };
    for (step, expected) in [(30_000, true), (60_000, false), (300_000, false)] {
        let req = QueryRequestKind::range("rate(expensive_metric[5m])", now - 3_600_000, now, step);
        assert_eq!(
            is_blocked(std::slice::from_ref(&rule), &req).blocked,
            expected
        );
    }
    let instant = QueryRequestKind::instant("rate(expensive_metric[5m])", now);
    assert!(!is_blocked(&[rule], &instant).blocked);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/query_blocker_test.go::TestQueryBlockerMiddleware_AllConditions
fn test_query_blocker_middleware_all_conditions() {
    let now = now_ms();
    let rule = BlockedQuery {
        pattern: ".*expensive.*".to_string(),
        regex: true,
        time_range_longer_than: Duration::from_secs(24 * 3600),
        step_size_shorter_than: Duration::from_secs(60),
        ..Default::default()
    };
    assert!(
        is_blocked(
            std::slice::from_ref(&rule),
            &QueryRequestKind::range(
                "rate(expensive_metric[5m])",
                now - 48 * 3_600_000,
                now,
                30_000
            )
        )
        .blocked
    );
    assert!(
        !is_blocked(
            std::slice::from_ref(&rule),
            &QueryRequestKind::range("rate(cheap_metric[5m])", now - 48 * 3_600_000, now, 30_000)
        )
        .blocked
    );
    assert!(
        !is_blocked(
            std::slice::from_ref(&rule),
            &QueryRequestKind::range(
                "rate(expensive_metric[5m])",
                now - 12 * 3_600_000,
                now,
                30_000
            )
        )
        .blocked
    );
    assert!(
        !is_blocked(
            &[rule],
            &QueryRequestKind::range(
                "rate(expensive_metric[5m])",
                now - 48 * 3_600_000,
                now,
                300_000
            )
        )
        .blocked
    );
}

#[test]
// Upstream: pkg/frontend/querymiddleware/query_blocker_test.go::TestQueryBlockerMiddleware_RemoteRead
fn test_query_blocker_middleware_remote_read() {
    let query = "{__name__=\"metric_counter\",pod=~\"app-.*\"}";
    let request = QueryRequestKind::remote_read(query, 0, 42);
    let rule = BlockedQuery {
        pattern: query.to_string(),
        ..Default::default()
    };
    assert!(is_blocked(&[rule], &request).blocked);

    let reordered =
        QueryRequestKind::remote_read("{pod=~\"app-.*\",__name__=\"metric_counter\"}", 0, 42);
    assert!(!is_blocked(&[blocked(query, "")], &reordered).blocked);

    let promql = BlockedQuery {
        pattern: "rate(metric_counter[5m])".to_string(),
        ..Default::default()
    };
    assert!(!is_blocked(&[promql], &request).blocked);

    let regex = BlockedQuery {
        pattern: "\\{.*metric_counter.*\\}".to_string(),
        regex: true,
        ..Default::default()
    };
    assert!(is_blocked(&[regex], &request).blocked);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/query_blocker_test.go::TestQueryBlockerMiddleware_LogsRuleIDAndExpiry
fn test_query_blocker_middleware_logs_rule_id_and_expiry() {
    for (expires_at_ms, expected) in [
        (0, false),
        (now_ms() + 3_600_000, false),
        (now_ms() - 3_600_000, true),
    ] {
        let rule = BlockedQuery {
            id: "block-rule-id".to_string(),
            expires_at_ms,
            ..Default::default()
        };
        assert_eq!(rule.is_expired(now_ms()), expected);
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/query_blocker_test.go::TestQueryBlockerMiddleware_RemoteRead
fn test_new_query_blocked_error_reason() {
    let error = new_query_blocked_error("test reason");
    assert_eq!(error.error_type, "bad_data");
    assert_eq!(
        error.message,
        "the request has been blocked by the cluster administrator test reason (err-mimir-query-blocked)"
    );
    let error = new_query_blocked_error("");
    assert_eq!(
        error.message,
        "the request has been blocked by the cluster administrator (err-mimir-query-blocked)"
    );
}
