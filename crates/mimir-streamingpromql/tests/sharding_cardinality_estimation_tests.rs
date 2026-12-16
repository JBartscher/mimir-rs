//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go

use std::time::Duration;

use mimir_promql::labels::{LabelMatcher, MatchType};
use mimir_promql::Expr;
use mimir_streamingpromql::optimize::ast::sharding::cardinality_estimation::{
    collect_selector_time_ranges, selector_cardinality_cache_key, selector_cardinality_cache_keys,
    selector_string, selector_string_without_sharding_matcher, test_config,
    write_selector_cardinality_entry, CacheCardinalityEstimator, CardinalityEstimationHistogram,
    CardinalityEstimator, CardinalityStoringPostProcessor, QueryCardinalityStats,
    RequestHintsCardinalityEstimator, SelectorCardinality, StatsLabelMatcher,
};
use mimir_streamingpromql::types::QueryTimeRange;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 3_600_000;

/// The single observation of a per-query histogram (empty if none), as the Go test reads it.
fn observed(
    cfg: &mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig,
    histogram: CardinalityEstimationHistogram,
    operation: &str,
) -> Vec<usize> {
    let observations = cfg.metrics.observations(histogram, operation);
    match observations.count {
        0 => Vec::new(),
        1 => vec![observations.sum as usize],
        n => panic!("expected at most one {operation} observation, got {n}"),
    }
}

fn parse(input: &str) -> Expr {
    mimir_streamingpromql::expression::parse_expression(input).unwrap_or_else(|e| panic!("{e}"))
}

fn stats_matcher(name: &str, value: &str) -> StatsLabelMatcher {
    StatsLabelMatcher {
        name: name.to_string(),
        value: value.to_string(),
        match_type: MatchType::Equal,
    }
}

fn foo_matchers() -> Vec<StatsLabelMatcher> {
    vec![stats_matcher("__name__", "foo")]
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestSelectorStringWithoutShardingMatcher
#[test]
fn test_selector_string_without_sharding_matcher() {
    let matchers = vec![
        StatsLabelMatcher {
            name: "env".into(),
            value: "prod".into(),
            match_type: MatchType::RegexMatch,
        },
        StatsLabelMatcher {
            name: "__name__".into(),
            value: "foo".into(),
            match_type: MatchType::Equal,
        },
    ];
    let (formatted, shard) = selector_string_without_sharding_matcher(&matchers);
    assert_eq!(r#"__name__="foo",env=~"prod""#, formatted);
    assert_eq!("", shard);

    let with_shard = vec![
        StatsLabelMatcher {
            name: "__name__".into(),
            value: "foo".into(),
            match_type: MatchType::Equal,
        },
        StatsLabelMatcher {
            name: "__query_shard__".into(),
            value: "1_of_4".into(),
            match_type: MatchType::Equal,
        },
    ];
    let (formatted_with_shard, shard) = selector_string_without_sharding_matcher(&with_shard);
    assert_eq!(r#"__name__="foo""#, formatted_with_shard);
    assert_eq!("1_of_4", shard);

    let without_shard = vec![StatsLabelMatcher {
        name: "__name__".into(),
        value: "foo".into(),
        match_type: MatchType::Equal,
    }];
    let (formatted_without_shard, _) = selector_string_without_sharding_matcher(&without_shard);
    assert_eq!(formatted_with_shard, formatted_without_shard);
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestCollectSelectorTimeRanges
#[test]
fn test_collect_selector_time_ranges() {
    let start_t = 2 * HOUR;
    let end_t = 3 * HOUR;
    let time_range = QueryTimeRange::new_range(start_t, end_t, MINUTE);
    let lookback_delta = Duration::from_secs(5 * 60);

    let ranges = collect_selector_time_ranges(&parse("foo"), time_range, lookback_delta);
    assert_eq!(1, ranges.len());
    assert_eq!(start_t - 5 * MINUTE + 1, ranges[0].min_t);
    assert_eq!(end_t, ranges[0].max_t);
    assert_eq!(r#"__name__="foo""#, selector_string(&ranges[0].matchers));

    let ranges = collect_selector_time_ranges(&parse("rate(bar[10m])"), time_range, lookback_delta);
    assert_eq!(1, ranges.len());
    assert_eq!(start_t - 10 * MINUTE + 1, ranges[0].min_t);
    assert_eq!(end_t, ranges[0].max_t);
    assert_eq!(r#"__name__="bar""#, selector_string(&ranges[0].matchers));

    let ranges =
        collect_selector_time_ranges(&parse("foo + rate(bar[10m])"), time_range, lookback_delta);
    assert_eq!(2, ranges.len());
    assert_eq!(r#"__name__="foo""#, selector_string(&ranges[0].matchers));
    assert_eq!(start_t - 5 * MINUTE + 1, ranges[0].min_t);
    assert_eq!(end_t, ranges[0].max_t);
    assert_eq!(r#"__name__="bar""#, selector_string(&ranges[1].matchers));
    assert_eq!(start_t - 10 * MINUTE + 1, ranges[1].min_t);
    assert_eq!(end_t, ranges[1].max_t);

    let mut smoothed = LabelMatcher::new(MatchType::Equal, "__name__", "foo").unwrap();
    let mut vs = mimir_promql::VectorSelector {
        unquoted_utf8_names: false,
        name: "foo".to_string(),
        original_offset_ns: 0,
        original_offset_expr: None,
        offset_ns: 0,
        timestamp: None,
        skip_histogram_buckets: false,
        start_or_end: mimir_promql::ItemType::Eof,
        label_matchers: vec![smoothed.clone()],
        bypass_empty_matcher_check: false,
        anchored: false,
        smoothed: true,
        pos_range: Default::default(),
    };
    smoothed = LabelMatcher::new(MatchType::Equal, "__name__", "foo").unwrap();
    vs.label_matchers = vec![smoothed];
    let expr = Expr::MatrixSelector(Box::new(mimir_promql::MatrixSelector {
        vector_selector: Box::new(Expr::VectorSelector(Box::new(vs))),
        range_ns: 10 * MINUTE * 1_000_000,
        range_expr: None,
        end_pos: 0,
    }));
    let ranges = collect_selector_time_ranges(&expr, time_range, lookback_delta);
    assert_eq!(1, ranges.len());
    assert_eq!(start_t - 5 * MINUTE - 10 * MINUTE + 1, ranges[0].min_t);
    assert_eq!(end_t + 5 * MINUTE, ranges[0].max_t);

    let ranges = collect_selector_time_ranges(
        &parse("max_over_time(rate(foo[7m])[1h:1m])"),
        time_range,
        lookback_delta,
    );
    assert_eq!(1, ranges.len());
    assert_eq!(start_t - (HOUR - MINUTE + 7 * MINUTE) + 1, ranges[0].min_t);
    assert_eq!(end_t, ranges[0].max_t);
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestSubqueryRangeShorterThanStepCanInvertQueriedTimeRange
#[test]
fn test_subquery_range_shorter_than_step_can_invert_queried_time_range() {
    let instant = QueryTimeRange::new_instant(20 * 24 * HOUR);
    let lookback_delta = Duration::from_secs(5 * 60);

    let cases = [
        ("[10m:5m]", "5m", false),
        ("[10m:30m]", "30m", false),
        ("[10m:1h]", "1h", false),
        ("[10m:2h]", "2h", false),
        ("[10m:6h]", "6h", false),
        ("[10m:1d]", "1d", false),
        ("[10m:3d]", "3d", true),
    ];

    for (name, step, expect_inverted) in cases {
        let query_expr = format!("sum_over_time(foo[10m:{step}])");
        let expr = parse(&query_expr);
        let ranges = collect_selector_time_ranges(&expr, instant, lookback_delta);
        assert_eq!(1, ranges.len(), "{name}");
        let (min_t, max_t) = (ranges[0].min_t, ranges[0].max_t);

        let (_, cfg) = test_config(false);
        let keys = selector_cardinality_cache_keys(&cfg, &query_expr, "foo", min_t, max_t, true)
            .unwrap_or_else(|e| panic!("{e}"));

        if expect_inverted {
            assert!(min_t > max_t, "{name}: expected inverted time range");
            assert!(keys.is_empty(), "{name}: expected no keys");
        } else {
            assert!(min_t <= max_t, "{name}: expected valid time range");
            assert!(!keys.is_empty(), "{name}: expected keys");
        }
    }
}

fn selector_range(time_range: QueryTimeRange, lookback_ms: i64) -> (i64, i64) {
    (time_range.start_t - lookback_ms + 1, time_range.end_t)
}

fn write_all_buckets(
    cfg: &mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig,
    original_expression: &str,
    matchers: &[StatsLabelMatcher],
    min_t: i64,
    max_t: i64,
    cardinality: u64,
) -> Vec<SelectorCardinality> {
    let (canonical, _) = selector_string_without_sharding_matcher(matchers);
    let keys =
        selector_cardinality_cache_keys(cfg, original_expression, &canonical, min_t, max_t, false)
            .unwrap_or_else(|e| panic!("{e}"));
    let mut out = Vec::new();
    for key in &keys {
        write_selector_cardinality_entry(cfg, key, cardinality).unwrap_or_else(|e| panic!("{e}"));
        out.push(SelectorCardinality {
            matchers: matchers.to_vec(),
            min_t: key.bucket_min_t,
            max_t: key.bucket_max_t,
            series_count: cardinality,
        });
    }
    out
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestCacheCardinalityEstimator
#[test]
fn test_cache_cardinality_estimator() {
    let start = 1_733_894_400_000i64; // 2024-12-11 03:00:00 UTC
    let end = start + 10 * MINUTE;
    let time_range = QueryTimeRange::new_range(start, end, MINUTE);
    let lookback_delta = Duration::from_secs(5 * 60);
    let (min_t, max_t) = selector_range(time_range, 5 * MINUTE);
    let bar_matchers = vec![stats_matcher("__name__", "bar")];

    {
        let (backend, cfg) = test_config(false);
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        let result = estimator
            .estimate_series_count("foo", &parse("foo"), time_range, lookback_delta, &mut stats)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(result.is_none());
        let cfg = estimator.cfg.clone();
        assert_eq!(1, backend.get_count());
        assert_eq!(1, backend.keys_count());
        assert!(stats.estimated_selector_cardinalities.is_empty());
        assert_eq!(0, stats.estimated_series_count);
        assert_eq!(0, cfg.metrics.lookups_hit());
        assert_eq!(1, cfg.metrics.lookups_total_miss());
    }

    {
        let (backend, cfg) = test_config(false);
        let expected = write_all_buckets(&cfg, "foo", &foo_matchers(), min_t, max_t, 1234);
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        let result = estimator
            .estimate_series_count("foo", &parse("foo"), time_range, lookback_delta, &mut stats)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(Some(1234), result);
        let cfg = estimator.cfg.clone();
        assert_eq!(1, backend.get_count());
        assert_eq!(1, backend.keys_count());
        assert_eq!(expected, stats.estimated_selector_cardinalities);
        assert_eq!(1234, stats.estimated_series_count);
        assert_eq!(1, cfg.metrics.lookups_hit());
    }

    {
        let (backend, cfg) = test_config(false);
        let mut expected = write_all_buckets(&cfg, "foo + bar", &foo_matchers(), min_t, max_t, 100);
        expected.extend(write_all_buckets(
            &cfg,
            "foo + bar",
            &bar_matchers,
            min_t,
            max_t,
            500,
        ));
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        let result = estimator
            .estimate_series_count(
                "foo + bar",
                &parse("foo + bar"),
                time_range,
                lookback_delta,
                &mut stats,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(Some(600), result);
        let cfg = estimator.cfg.clone();
        assert_eq!(1, backend.get_count());
        assert_eq!(2, backend.keys_count());
        assert_eq!(expected, stats.estimated_selector_cardinalities);
        assert_eq!(600, stats.estimated_series_count);
        assert_eq!(1, cfg.metrics.lookups_hit());
    }

    {
        let (backend, cfg) = test_config(false);
        let expected = write_all_buckets(&cfg, "foo + foo", &foo_matchers(), min_t, max_t, 100);
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        let result = estimator
            .estimate_series_count(
                "foo + foo",
                &parse("foo + foo"),
                time_range,
                lookback_delta,
                &mut stats,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(Some(100), result);
        assert_eq!(1, backend.get_count());
        assert_eq!(1, backend.keys_count());
        assert_eq!(expected, stats.estimated_selector_cardinalities);
        assert_eq!(100, stats.estimated_series_count);
    }

    {
        let (backend, cfg) = test_config(false);
        let expected = write_all_buckets(&cfg, "foo + bar", &foo_matchers(), min_t, max_t, 100);
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        let result = estimator
            .estimate_series_count(
                "foo + bar",
                &parse("foo + bar"),
                time_range,
                lookback_delta,
                &mut stats,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(result.is_none());
        let cfg = estimator.cfg.clone();
        assert_eq!(1, backend.get_count());
        assert_eq!(2, backend.keys_count());
        assert_eq!(expected, stats.estimated_selector_cardinalities);
        assert_eq!(0, stats.estimated_series_count);
        assert_eq!(1, cfg.metrics.lookups_partial_miss());
    }

    {
        let (backend, cfg) = test_config(false);
        let wide_time_range = QueryTimeRange::new_range(start, start + 24 * HOUR, MINUTE);
        let (min_t, max_t) = (
            wide_time_range.start_t - 5 * MINUTE + 1,
            wide_time_range.end_t,
        );
        let canonical = r#"__name__="foo""#;
        let keys = selector_cardinality_cache_keys(&cfg, "foo", canonical, min_t, max_t, false)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(keys.len() > 1);
        let mut expected = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            let cardinality = if i == 1 { 9999 } else { ((i + 1) * 10) as u64 };
            write_selector_cardinality_entry(&cfg, key, cardinality)
                .unwrap_or_else(|e| panic!("{e}"));
            expected.push(SelectorCardinality {
                matchers: foo_matchers(),
                min_t: key.bucket_min_t,
                max_t: key.bucket_max_t,
                series_count: cardinality,
            });
        }
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        let result = estimator
            .estimate_series_count(
                "foo",
                &parse("foo"),
                wide_time_range,
                lookback_delta,
                &mut stats,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(Some(9999), result);
        assert_eq!(1, backend.get_count());
        assert_eq!(keys.len(), backend.keys_count());
        assert_eq!(expected, stats.estimated_selector_cardinalities);
        assert_eq!(9999, stats.estimated_series_count);
    }

    {
        let (backend, cfg) = test_config(false);
        let canonical = r#"__name__="foo""#;
        let keys = selector_cardinality_cache_keys(&cfg, "foo", canonical, min_t, max_t, false)
            .unwrap_or_else(|e| panic!("{e}"));
        for key in &keys {
            let mut key = key.clone();
            key.plain = Some(b"corrupted".to_vec());
            write_selector_cardinality_entry(&cfg, &key, 4321).unwrap_or_else(|e| panic!("{e}"));
        }
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        let result = estimator
            .estimate_series_count("foo", &parse("foo"), time_range, lookback_delta, &mut stats)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(result.is_none());
        let cfg = estimator.cfg.clone();
        assert_eq!(1, backend.get_count());
        assert_eq!(1, backend.keys_count());
        assert!(stats.estimated_selector_cardinalities.is_empty());
        assert_eq!(0, stats.estimated_series_count);
        assert_eq!(1, cfg.metrics.lookups_total_miss());
    }

    {
        let (backend, mut cfg) = test_config(false);
        cfg.max_buckets_read_per_selector = 4;
        cfg.bucket_size = Duration::from_secs(1);
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        let result = estimator
            .estimate_series_count("foo", &parse("foo"), time_range, lookback_delta, &mut stats)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(result.is_none());
        let cfg = estimator.cfg.clone();
        assert_eq!(1, backend.get_count());
        assert_eq!(4, backend.keys_count());
        assert!(stats.estimated_selector_cardinalities.is_empty());
        assert_eq!(0, stats.estimated_series_count);
        assert_eq!(1, cfg.metrics.lookups_total_miss());
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestSelectorCardinalityCacheKeys
#[test]
fn test_selector_cardinality_cache_keys() {
    let bucket_size = 5 * MINUTE;
    let max_buckets = 10;
    let cases = [
        ("start and end are the same", 1, 1, vec![0]),
        (
            "number of buckets queried is much less than limit",
            0,
            bucket_size + 1,
            vec![0, 1],
        ),
        (
            "number of buckets queried is exactly the limit",
            0,
            bucket_size * (max_buckets - 1),
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
        ),
        (
            "number of buckets queried is just beyond the limit, only one needs to be dropped",
            0,
            bucket_size * max_buckets,
            vec![0, 1, 2, 3, 4, 6, 7, 8, 9, 10],
        ),
        (
            "number of buckets queried is well beyond the limit, every second bucket needs to be dropped",
            0,
            (bucket_size * 19) - 1,
            vec![0, 2, 4, 6, 8, 10, 12, 14, 16, 18],
        ),
        (
            "number of buckets queried is more than double the limit, three in every four buckets needs to be dropped",
            0,
            (bucket_size * 39) - 1,
            vec![0, 4, 8, 12, 16, 20, 24, 28, 32, 36],
        ),
    ];

    for (name, min_t, max_t, expected_indices) in cases {
        let (_, mut cfg) = test_config(false);
        cfg.bucket_size = Duration::from_millis(bucket_size as u64);
        cfg.max_buckets_read_per_selector = max_buckets;
        let actual_keys =
            selector_cardinality_cache_keys(&cfg, "foo + bar", "foo", min_t, max_t, true)
                .unwrap_or_else(|e| panic!("{e}"));
        let mut actual_indices = Vec::new();
        for key in &actual_keys {
            let expected_key_for_index = expected_indices.iter().find(|idx| {
                let expected =
                    selector_cardinality_cache_key(&cfg, "foo + bar", "foo", **idx, 0, 0).unwrap();
                expected.hashed == key.hashed
            });
            actual_indices.push(expected_key_for_index.copied());
        }
        let actual_indices: Vec<i64> = actual_indices.into_iter().flatten().collect();
        assert_eq!(expected_indices, actual_indices, "{name}");
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestSelectorCardinalityCacheKey_DifferentOriginalExpressions
#[test]
fn test_selector_cardinality_cache_key_different_original_expressions() {
    let (_, cfg) = test_config(false);
    let key_for_foo = selector_cardinality_cache_key(&cfg, "foo", "foo", 0, 1000, 2000).unwrap();
    let key_for_foo_bar =
        selector_cardinality_cache_key(&cfg, "foo+bar", "foo", 0, 1000, 2000).unwrap();
    assert_ne!(key_for_foo.hashed, key_for_foo_bar.hashed);
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestSelectorCardinalityCacheKey_CryptographicHashingEnabled
#[test]
fn test_selector_cardinality_cache_key_cryptographic_hashing_enabled() {
    let (_, cfg) = test_config(true);
    let key = selector_cardinality_cache_key(&cfg, "foo", "foo", 0, 1000, 2000).unwrap();
    assert!(key.plain.is_none());
    assert!(!key.hashed.is_empty());
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestRequestHintsCardinalityEstimator
#[test]
fn test_request_hints_cardinality_estimator() {
    let estimator = RequestHintsCardinalityEstimator::new();
    let time_range = QueryTimeRange::new_instant(0);
    let expr = parse("foo");

    assert_eq!(
        None,
        estimator.estimate_series_count(None, &expr, time_range, Duration::ZERO)
    );
    assert_eq!(
        Some(100),
        estimator.estimate_series_count(Some(100), &expr, time_range, Duration::ZERO)
    );
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestCardinalityStoringPostProcessor
#[test]
fn test_cardinality_storing_post_processor() {
    let start = 1_733_894_400_000i64;
    let end = start + 10 * MINUTE;
    let time_range = QueryTimeRange::new_range(start, end, MINUTE);
    let lookback_delta = Duration::from_secs(5 * 60);
    let (min_t, max_t) = selector_range(time_range, 5 * MINUTE);

    let shard_matcher = |value: &str| StatsLabelMatcher {
        name: "__query_shard__".into(),
        value: value.into(),
        match_type: MatchType::Equal,
    };
    let foo_with = |extra: Vec<StatsLabelMatcher>| {
        let mut m = foo_matchers();
        m.extend(extra);
        m
    };
    let original_expression = "foo";

    let estimate_foo =
        |cfg: &mut mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig| {
            let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
            let mut stats = QueryCardinalityStats::default();
            estimator
                .estimate_series_count(
                    original_expression,
                    &parse(original_expression),
                    time_range,
                    lookback_delta,
                    &mut stats,
                )
                .unwrap_or_else(|e| panic!("{e}"))
        };

    {
        let (backend, mut cfg) = test_config(false);
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &[], &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        assert_eq!(0, backend.set_count());
        assert!(estimate_foo(&mut cfg).is_none());
    }

    {
        let (backend, mut cfg) = test_config(false);
        let seen = vec![SelectorCardinality {
            matchers: foo_matchers(),
            min_t,
            max_t,
            series_count: 1234,
        }];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        assert_eq!(1, backend.set_count());
        assert_eq!(Some(1234), estimate_foo(&mut cfg));
    }

    {
        let (backend, mut cfg) = test_config(true);
        let seen = vec![SelectorCardinality {
            matchers: foo_matchers(),
            min_t,
            max_t,
            series_count: 1234,
        }];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        assert_eq!(1, backend.set_count());
        assert_eq!(Some(1234), estimate_foo(&mut cfg));
    }

    {
        let (backend, mut cfg) = test_config(false);
        let seen = vec![SelectorCardinality {
            matchers: foo_matchers(),
            min_t,
            max_t,
            series_count: 0,
        }];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        assert_eq!(1, backend.set_count());
        assert_eq!(Some(0), estimate_foo(&mut cfg));
    }

    {
        let (backend, mut cfg) = test_config(false);
        let seen = vec![
            SelectorCardinality {
                matchers: foo_with(vec![shard_matcher("1_of_2")]),
                min_t,
                max_t,
                series_count: 30,
            },
            SelectorCardinality {
                matchers: foo_with(vec![shard_matcher("2_of_2")]),
                min_t,
                max_t,
                series_count: 40,
            },
        ];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        assert_eq!(1, backend.set_count());
        assert_eq!(Some(70), estimate_foo(&mut cfg));
    }

    {
        let (backend, mut cfg) = test_config(false);
        let seen = vec![
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t,
                max_t,
                series_count: 50,
            },
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t,
                max_t,
                series_count: 50,
            },
        ];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        assert_eq!(1, backend.set_count());
        assert_eq!(Some(50), estimate_foo(&mut cfg));
    }

    let run_update_test = |(backend, mut cfg): (
        std::sync::Arc<mimir_streamingpromql::caching::InMemoryCache>,
        mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig,
    ),
                           existing: u64,
                           seen: u64|
     -> usize {
        cfg.bucket_size = Duration::from_millis(1);
        cfg.max_buckets_read_per_selector = i64::MAX;
        let existing = vec![SelectorCardinality {
            matchers: foo_matchers(),
            min_t: 5,
            max_t: 5,
            series_count: existing,
        }];
        let seen = vec![SelectorCardinality {
            matchers: foo_matchers(),
            min_t: 5,
            max_t: 5,
            series_count: seen,
        }];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &existing)
            .unwrap_or_else(|e| panic!("{e}"));
        backend.set_count()
    };

    assert_eq!(0, run_update_test(test_config(false), 1001, 1000));
    assert_eq!(0, run_update_test(test_config(false), 0, 0));
    assert_eq!(0, run_update_test(test_config(false), 1000, 1099));
    assert_eq!(1, run_update_test(test_config(false), 1000, 1100));

    {
        let (backend, mut cfg) = test_config(false);
        cfg.bucket_size = Duration::from_millis(1);
        cfg.max_buckets_read_per_selector = i64::MAX;
        let existing = vec![
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 5,
                max_t: 5,
                series_count: 1000,
            },
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 7,
                max_t: 7,
                series_count: 910,
            },
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 9,
                max_t: 9,
                series_count: 915,
            },
        ];
        let seen = vec![
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 5,
                max_t: 5,
                series_count: 1100,
            },
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 7,
                max_t: 7,
                series_count: 900,
            },
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 9,
                max_t: 9,
                series_count: 915,
            },
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 11,
                max_t: 11,
                series_count: 805,
            },
        ];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &existing)
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        assert_eq!(2, backend.set_count());
        assert!(backend.entries().contains_key(
            &selector_cardinality_cache_key(
                &cfg,
                original_expression,
                r#"__name__="foo""#,
                5,
                5,
                5
            )
            .unwrap()
            .hashed
        ));
        assert!(backend.entries().contains_key(
            &selector_cardinality_cache_key(
                &cfg,
                original_expression,
                r#"__name__="foo""#,
                11,
                11,
                11
            )
            .unwrap()
            .hashed
        ));
    }

    {
        let (backend, mut cfg) = test_config(false);
        let seen = vec![
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 5,
                max_t: 5,
                series_count: 1100,
            },
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 7,
                max_t: 7,
                series_count: 2200,
            },
        ];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        let keys = selector_cardinality_cache_keys(
            &cfg,
            original_expression,
            r#"__name__="foo""#,
            5,
            7,
            false,
        )
        .unwrap();
        assert_eq!(1, keys.len());
        assert!(backend.entries().contains_key(&keys[0].hashed));
        let entry: mimir_proto::streamingpromqlpb::sharding::SelectorCardinalityStatistics =
            prost::Message::decode(backend.entries()[&keys[0].hashed].value.as_slice()).unwrap();
        assert_eq!(2200, entry.cardinality);
    }

    for (unsharded, expected) in [(1200, 2100), (2200, 2200)] {
        let (backend, mut cfg) = test_config(false);
        let seen = vec![
            SelectorCardinality {
                matchers: foo_with(vec![shard_matcher("1_of_2")]),
                min_t: 5,
                max_t: 5,
                series_count: 1100,
            },
            SelectorCardinality {
                matchers: foo_with(vec![shard_matcher("2_of_2")]),
                min_t: 5,
                max_t: 5,
                series_count: 1000,
            },
            SelectorCardinality {
                matchers: foo_with(vec![shard_matcher("1_of_3")]),
                min_t: 5,
                max_t: 5,
                series_count: 1300,
            },
            SelectorCardinality {
                matchers: foo_with(vec![shard_matcher("2_of_3")]),
                min_t: 5,
                max_t: 5,
                series_count: 100,
            },
            SelectorCardinality {
                matchers: foo_with(vec![shard_matcher("3_of_3")]),
                min_t: 5,
                max_t: 5,
                series_count: 100,
            },
            SelectorCardinality {
                matchers: foo_matchers(),
                min_t: 5,
                max_t: 5,
                series_count: unsharded,
            },
        ];
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process(original_expression, &seen, &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg.clone();
        let keys = selector_cardinality_cache_keys(
            &cfg,
            original_expression,
            r#"__name__="foo""#,
            5,
            5,
            false,
        )
        .unwrap();
        assert_eq!(1, keys.len());
        assert!(backend.entries().contains_key(&keys[0].hashed));
        let entry: mimir_proto::streamingpromqlpb::sharding::SelectorCardinalityStatistics =
            prost::Message::decode(backend.entries()[&keys[0].hashed].value.as_slice()).unwrap();
        assert_eq!(expected, entry.cardinality);
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation_test.go::TestCardinalityEstimationCacheKeyMetrics
#[test]
fn test_cardinality_estimation_cache_key_metrics() {
    let start = 1_733_894_400_000i64;
    let lookback_delta = Duration::from_secs(5 * 60);

    let generated_keys =
        |cfg: &mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig,
         expression: &str,
         selector: &str,
         min_t: i64,
         max_t: i64,
         limit: bool|
         -> (usize, usize) {
            let keys =
                selector_cardinality_cache_keys(cfg, expression, selector, min_t, max_t, limit)
                    .unwrap_or_else(|e| panic!("{e}"));
            let bytes: usize = keys.iter().map(|k| k.size()).sum();
            (keys.len(), bytes)
        };

    {
        let (_, mut cfg) = test_config(false);
        let expression = "foo + bar";
        let time_range = QueryTimeRange::new_range(start, start + 12 * HOUR, MINUTE);
        let (min_t, max_t) = selector_range(time_range, 5 * MINUTE);
        let (foo_keys, foo_bytes) =
            generated_keys(&cfg, expression, r#"__name__="foo""#, min_t, max_t, true);
        let (bar_keys, bar_bytes) =
            generated_keys(&cfg, expression, r#"__name__="bar""#, min_t, max_t, true);
        assert!(foo_keys >= 3);
        assert!(bar_keys >= 3);
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        estimator
            .estimate_series_count(
                expression,
                &parse(expression),
                time_range,
                lookback_delta,
                &mut stats,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = estimator.cfg.clone();
        assert_eq!(
            vec![foo_keys + bar_keys],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "read")
        );
        assert_eq!(
            vec![foo_bytes + bar_bytes],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "read"
            )
        );
    }

    {
        let (_, mut cfg) = test_config(false);
        let expression = "foo + bar";
        let time_range = QueryTimeRange::new_range(start, start + 60 * 24 * HOUR, HOUR);
        let (min_t, max_t) = selector_range(time_range, 5 * MINUTE);
        let (foo_keys, foo_bytes) =
            generated_keys(&cfg, expression, r#"__name__="foo""#, min_t, max_t, true);
        let (_, bar_bytes) =
            generated_keys(&cfg, expression, r#"__name__="bar""#, min_t, max_t, true);
        assert_eq!(cfg.max_buckets_read_per_selector as usize, foo_keys);
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        estimator
            .estimate_series_count(
                expression,
                &parse(expression),
                time_range,
                lookback_delta,
                &mut stats,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = estimator.cfg.clone();
        assert_eq!(
            vec![2 * cfg.max_buckets_read_per_selector as usize],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "read")
        );
        assert_eq!(
            vec![foo_bytes + bar_bytes],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "read"
            )
        );
    }

    {
        let (_, mut cfg) = test_config(false);
        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        estimator
            .estimate_series_count(
                "vector(1)",
                &parse("vector(1)"),
                QueryTimeRange::new_instant(start),
                lookback_delta,
                &mut stats,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = estimator.cfg.clone();
        assert!(observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "read").is_empty());
    }

    let post_process =
        |mut cfg: mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig,
         expression: &str,
         min_t: i64,
         max_t: i64,
         existing: Vec<SelectorCardinality>|
         -> mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig {
            let seen: Vec<SelectorCardinality> = ["1_of_2", "2_of_2"]
                .iter()
                .map(|shard| SelectorCardinality {
                    matchers: vec![
                        stats_matcher("__name__", "foo"),
                        StatsLabelMatcher {
                            name: "__query_shard__".into(),
                            value: (*shard).into(),
                            match_type: MatchType::Equal,
                        },
                    ],
                    min_t,
                    max_t,
                    series_count: 10,
                })
                .collect();
            let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
            post.post_process(expression, &seen, &existing)
                .unwrap_or_else(|e| panic!("{e}"));
            cfg = post.cfg.clone();
            cfg
        };

    {
        let (_, mut cfg) = test_config(false);
        let expression = "foo";
        let time_range = QueryTimeRange::new_range(start, start + 12 * HOUR, MINUTE);
        let (min_t, max_t) = selector_range(time_range, 5 * MINUTE);
        let (bucket_keys, bucket_bytes) =
            generated_keys(&cfg, expression, r#"__name__="foo""#, min_t, max_t, false);
        assert!(bucket_keys >= 3);
        cfg = post_process(cfg, expression, min_t, max_t, vec![]);
        assert_eq!(
            vec![bucket_keys],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "seen")
        );
        assert_eq!(
            vec![bucket_bytes],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "seen"
            )
        );
        assert_eq!(
            vec![bucket_keys],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "write")
        );
        assert_eq!(
            vec![bucket_bytes],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "write"
            )
        );
    }

    {
        let (_, mut cfg) = test_config(false);
        let expression = "foo";
        let time_range = QueryTimeRange::new_range(start, start + 12 * HOUR, MINUTE);
        let (min_t, max_t) = selector_range(time_range, 5 * MINUTE);
        let keys = selector_cardinality_cache_keys(
            &cfg,
            expression,
            r#"__name__="foo""#,
            min_t,
            max_t,
            false,
        )
        .unwrap();
        assert!(keys.len() >= 3);
        let bucket_bytes: usize = keys.iter().map(|k| k.size()).sum();
        let skipped = &keys[0];
        cfg = post_process(
            cfg,
            expression,
            min_t,
            max_t,
            vec![SelectorCardinality {
                matchers: foo_matchers(),
                min_t: skipped.bucket_min_t,
                max_t: skipped.bucket_max_t,
                series_count: 20,
            }],
        );
        assert_eq!(
            vec![keys.len()],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "seen")
        );
        assert_eq!(
            vec![keys.len() - 1],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "write")
        );
        assert_eq!(
            vec![bucket_bytes],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "seen"
            )
        );
        assert_eq!(
            vec![bucket_bytes - skipped.size()],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "write"
            )
        );
    }

    {
        let (_, mut cfg) = test_config(true);
        let expression = "foo";
        let time_range = QueryTimeRange::new_range(start, start + 12 * HOUR, MINUTE);
        let (min_t, max_t) = selector_range(time_range, 5 * MINUTE);
        let keys = selector_cardinality_cache_keys(
            &cfg,
            expression,
            r#"__name__="foo""#,
            min_t,
            max_t,
            false,
        )
        .unwrap();
        assert!(keys.len() >= 3);
        let bucket_bytes: usize = keys.iter().map(|k| k.hashed.len()).sum();
        assert!(bucket_bytes > 0);
        assert!(keys.iter().all(|k| k.plain.is_none()));

        let mut estimator = CacheCardinalityEstimator::new(cfg.clone());
        let mut stats = QueryCardinalityStats::default();
        estimator
            .estimate_series_count(
                expression,
                &parse(expression),
                time_range,
                lookback_delta,
                &mut stats,
            )
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = estimator.cfg.clone();
        cfg = post_process(cfg, expression, min_t, max_t, vec![]);
        assert_eq!(
            vec![keys.len()],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "read")
        );
        assert_eq!(
            vec![bucket_bytes],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "read"
            )
        );
        assert_eq!(
            vec![keys.len()],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "seen")
        );
        assert_eq!(
            vec![bucket_bytes],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "seen"
            )
        );
        assert_eq!(
            vec![keys.len()],
            observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "write")
        );
        assert_eq!(
            vec![bucket_bytes],
            observed(
                &cfg,
                CardinalityEstimationHistogram::KeysPerQueryBytes,
                "write"
            )
        );
    }

    {
        let (_, mut cfg) = test_config(false);
        let mut post = CardinalityStoringPostProcessor::new(cfg.clone());
        post.post_process("foo", &[], &[])
            .unwrap_or_else(|e| panic!("{e}"));
        cfg = post.cfg;
        assert!(observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "seen").is_empty());
        assert!(observed(&cfg, CardinalityEstimationHistogram::KeysPerQuery, "write").is_empty());
    }
}
