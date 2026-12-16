#![allow(clippy::unwrap_used)]
//! Ported engine unit tests from
//! github.com/prometheus/prometheus/promql/engine_test.go.

mod engine_unit_support;

use std::sync::Arc;
use std::time::Duration;

use engine_unit_support::*;
use mimir_promql::engine::{
    Engine, EngineError, EngineOpts, EvalSample, QueryOpts, StaticSeries, Value,
};
use mimir_promql::labels::Labels;
use mimir_promql::{Parser, PromQLParser};

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestEngineEvalStmtTimestamps
fn test_engine_eval_stmt_timestamps() {
    let (_, queryable) = loaded(
        "load 10s
  metric 1 2
",
    );
    let eng = engine();

    let value = instant(&eng, queryable.clone(), "1", 1000);
    assert_eq!(ScalarValue(1.0, 1000), scalar_of(value));

    let vector = as_vector(instant(&eng, queryable.clone(), "metric", 1000));
    assert_vector_eq(
        &[EvalSample::float(metric("metric"), 1000, 1.0)],
        &vector,
        "instant metric",
    );

    let matrix = as_matrix(instant(&eng, queryable.clone(), "metric[20s]", 10_000));
    assert_eq!(
        vec![float_series(metric("metric"), &[(0, 1.0), (10_000, 2.0)])],
        matrix
    );

    let matrix = as_matrix(range(&eng, queryable.clone(), "1", 0, 2000, 1000));
    assert_eq!(
        vec![float_series(
            Labels::empty(),
            &[(0, 1.0), (1000, 1.0), (2000, 1.0)]
        )],
        matrix
    );

    let matrix = as_matrix(range(&eng, queryable.clone(), "metric", 0, 2000, 1000));
    assert_eq!(
        vec![float_series(
            metric("metric"),
            &[(0, 1.0), (1000, 1.0), (2000, 1.0)]
        )],
        matrix
    );

    let matrix = as_matrix(range(&eng, queryable.clone(), "metric", 0, 10_000, 5000));
    assert_eq!(
        vec![float_series(
            metric("metric"),
            &[(0, 1.0), (5000, 1.0), (10_000, 2.0)]
        )],
        matrix
    );

    let (_, parsed) = PromQLParser::new(Default::default())
        .parse_expr_bytes(b"count_values(\"wrong label!\xff\", metric)");
    let err = parsed
        .err()
        .unwrap_or_else(|| panic!("expected parse error"));
    assert!(err.error_string().contains("invalid UTF-8"), "{err}");
}

struct ScalarValue(f64, i64);

fn scalar_of(value: Value) -> ScalarValue {
    let s = as_scalar(value);
    ScalarValue(s.v, s.t)
}

impl PartialEq for ScalarValue {
    fn eq(&self, other: &Self) -> bool {
        (self.0.is_nan() && other.0.is_nan() || self.0 == other.0) && self.1 == other.1
    }
}

impl std::fmt::Debug for ScalarValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ScalarValue({}, {})", self.0, self.1)
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestEngineOptsValidation
fn test_engine_opts_validation() {
    let cases: Vec<(EngineOpts, &str, bool, &str)> = vec![
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "metric @ 100",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "rate(metric[1m] @ 100)",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "rate(metric[1h:1m] @ 100)",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "metric @ start()",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "rate(metric[1m] @ start())",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "rate(metric[1h:1m] @ start())",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "metric @ end()",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "rate(metric[1m] @ end())",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: false,
                ..Default::default()
            },
            "rate(metric[1h:1m] @ end())",
            true,
            "@ modifier is not enabled",
        ),
        (
            EngineOpts {
                enable_at_modifier: true,
                ..Default::default()
            },
            "metric @ 100",
            false,
            "",
        ),
        (
            EngineOpts {
                enable_at_modifier: true,
                ..Default::default()
            },
            "rate(metric[1m] @ start())",
            false,
            "",
        ),
        (
            EngineOpts {
                enable_at_modifier: true,
                ..Default::default()
            },
            "rate(metric[1h:1m] @ end())",
            false,
            "",
        ),
        (
            EngineOpts {
                enable_negative_offset: false,
                ..Default::default()
            },
            "metric offset -1s",
            true,
            "negative offset is not enabled",
        ),
        (
            EngineOpts {
                enable_negative_offset: true,
                ..Default::default()
            },
            "metric offset -1s",
            false,
            "",
        ),
        (
            EngineOpts {
                enable_at_modifier: true,
                enable_negative_offset: true,
                ..Default::default()
            },
            "metric @ 100 offset -2m",
            false,
            "",
        ),
        (
            EngineOpts {
                enable_at_modifier: true,
                enable_negative_offset: true,
                ..Default::default()
            },
            "metric offset -2m @ 100",
            false,
            "",
        ),
    ];
    let queryable = Arc::new(StaticSeries::new(Vec::new()));
    for (opts, query, fail, message) in cases {
        let eng = engine_with(opts);
        let instant_result = eng.new_instant_query(queryable.clone(), None, query, 10_000);
        let range_result = eng.new_range_query(queryable.clone(), None, query, 0, 10_000, 1000);
        if fail {
            for result in [instant_result, range_result] {
                let err = result
                    .err()
                    .unwrap_or_else(|| panic!("{query}: expected error"));
                assert_eq!(
                    EngineError::InvalidQuery(message.to_string()),
                    err,
                    "{query}"
                );
            }
        } else {
            assert!(instant_result.is_ok(), "{query}");
            assert!(range_result.is_ok(), "{query}");
        }
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestEngine_Close
fn test_engine_close() {
    let eng = Engine::new(EngineOpts {
        max_samples: 0,
        timeout: Duration::from_secs(100),
        lookback_delta: Duration::ZERO,
        enable_delayed_name_removal: true,
        ..Default::default()
    });
    assert!(eng.close().is_ok());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestExtendedRangeSelectors
fn test_extended_range_selectors() {
    let (_, queryable) = loaded(
        "load 10s
  metric 1+1x10
  withreset 1+1x4 1+1x5
  notregular 0 5 100 2 8
",
    );
    let eng = engine();

    let cases: Vec<(&str, i64, Vec<mimir_promql::engine::Series>)> = vec![
        (
            "metric[10s] smoothed",
            10_000,
            vec![float_series(metric("metric"), &[(0, 1.0), (10_000, 2.0)])],
        ),
        (
            "metric[10s] smoothed",
            15_000,
            vec![float_series(
                metric("metric"),
                &[(5000, 1.5), (10_000, 2.0), (15_000, 2.5)],
            )],
        ),
        (
            "metric[10s] smoothed",
            5000,
            vec![float_series(
                metric("metric"),
                &[(-5000, 1.0), (0, 1.0), (5000, 1.5)],
            )],
        ),
        (
            "metric[10s] smoothed",
            105_000,
            vec![float_series(
                metric("metric"),
                &[(95_000, 10.5), (100_000, 11.0), (105_000, 11.0)],
            )],
        ),
        (
            "withreset[10s] smoothed",
            45_000,
            vec![float_series(
                metric("withreset"),
                &[(35_000, 4.5), (40_000, 5.0), (45_000, 3.0)],
            )],
        ),
        (
            "metric[10s] anchored",
            10_000,
            vec![float_series(metric("metric"), &[(0, 1.0), (10_000, 2.0)])],
        ),
        (
            "metric[10s] anchored",
            15_000,
            vec![float_series(
                metric("metric"),
                &[(5000, 1.0), (10_000, 2.0), (15_000, 2.0)],
            )],
        ),
        (
            "metric[10s] anchored",
            5000,
            vec![float_series(
                metric("metric"),
                &[(-5000, 1.0), (0, 1.0), (5000, 1.0)],
            )],
        ),
        (
            "metric[10s] anchored",
            105_000,
            vec![float_series(
                metric("metric"),
                &[(95_000, 10.0), (100_000, 11.0), (105_000, 11.0)],
            )],
        ),
        (
            "withreset[10s] anchored",
            45_000,
            vec![float_series(
                metric("withreset"),
                &[(35_000, 4.0), (40_000, 5.0), (45_000, 5.0)],
            )],
        ),
        (
            "notregular[20s] smoothed",
            30_000,
            vec![float_series(
                metric("notregular"),
                &[(10_000, 5.0), (20_000, 100.0), (30_000, 2.0)],
            )],
        ),
        (
            "notregular[20s] anchored",
            30_000,
            vec![float_series(
                metric("notregular"),
                &[(10_000, 5.0), (20_000, 100.0), (30_000, 2.0)],
            )],
        ),
    ];
    for (query, ts, expected) in cases {
        let actual = sorted(as_matrix(instant(&eng, queryable.clone(), query, ts)));
        assert_eq!(expected, actual, "{query} at {ts}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestParserConfigIsolation
fn test_parser_config_isolation() {
    let (_, queryable) = loaded(
        "load 10s
  metric 1+1x10
",
    );
    let query = "mad_over_time(metric[10s])";

    let disabled = Engine::new(EngineOpts {
        max_samples: 1000,
        timeout: Duration::from_secs(10),
        parser: Some(Arc::new(PromQLParser::new(mimir_promql::Options {
            enable_experimental_functions: false,
            ..Default::default()
        }))),
        ..Default::default()
    });
    let err = disabled
        .new_instant_query(queryable.clone(), None, query, 10_000)
        .err()
        .unwrap_or_else(|| panic!("expected parse error"));
    assert!(err.to_string().contains("parse"), "{err}");

    let enabled = Engine::new(EngineOpts {
        max_samples: 1000,
        timeout: Duration::from_secs(10),
        parser: Some(Arc::new(PromQLParser::new(mimir_promql::Options {
            enable_experimental_functions: true,
            ..Default::default()
        }))),
        ..Default::default()
    });
    let q = enabled
        .new_instant_query(queryable, None, query, 10_000)
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(q.exec().error().is_none());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryLookbackDelta
fn test_query_lookback_delta() {
    let (_, queryable) = loaded(
        "load 5m
  metric 0 1 2
",
    );
    let last_datapoint_ts = 600_000;
    let cases: Vec<(&str, i64, Duration, Duration, bool)> = vec![
        (
            "default lookback delta",
            last_datapoint_ts + 300_000 - 1,
            Duration::ZERO,
            Duration::ZERO,
            true,
        ),
        (
            "outside default lookback delta",
            last_datapoint_ts + 300_000,
            Duration::ZERO,
            Duration::ZERO,
            false,
        ),
        (
            "custom engine lookback delta",
            last_datapoint_ts + 600_000 - 1,
            Duration::from_secs(600),
            Duration::ZERO,
            true,
        ),
        (
            "outside custom engine lookback delta",
            last_datapoint_ts + 600_000,
            Duration::from_secs(600),
            Duration::ZERO,
            false,
        ),
        (
            "custom query lookback delta",
            last_datapoint_ts + 1_200_000 - 1,
            Duration::from_secs(600),
            Duration::from_secs(1200),
            true,
        ),
        (
            "outside custom query lookback delta",
            last_datapoint_ts + 1_200_000,
            Duration::from_secs(600),
            Duration::from_secs(1200),
            false,
        ),
        (
            "negative custom query lookback delta",
            last_datapoint_ts + 1_200_000 - 1,
            Duration::from_secs(600),
            Duration::from_secs(1200),
            true,
        ),
    ];
    for (name, ts, engine_lookback, query_lookback, expect_samples) in cases {
        let eng = Engine::new(EngineOpts {
            lookback_delta: engine_lookback,
            ..Default::default()
        });
        let opts = QueryOpts {
            lookback_delta: query_lookback,
            ..Default::default()
        };
        let q = eng
            .new_instant_query(queryable.clone(), Some(opts), "metric", ts)
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let res = q.exec();
        assert!(res.error().is_none(), "{name}: {:?}", res.error());
        let vector = as_vector(res.value.unwrap_or(Value::Vector(Vec::new())));
        assert_eq!(expect_samples, !vector.is_empty(), "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryStartTimestampsOverride
fn test_query_start_timestamps_override() {
    let (_, queryable) = loaded(
        "load 10s
  metric@st 0 -5s
  metric 1 1
",
    );
    let cases = [
        (
            "override to false (engine default: true)",
            true,
            Some(false),
            0.0,
        ),
        ("override to true on false default", false, Some(true), 2.0),
        (
            "default is used when nil (engine default: true)",
            true,
            None,
            2.0,
        ),
        (
            "default is used when nil (engine default: false)",
            false,
            None,
            0.0,
        ),
    ];
    for (name, engine_st, query_st, expected) in cases {
        let eng = Engine::new(EngineOpts {
            use_start_timestamps: engine_st,
            timeout: Duration::from_secs(300),
            ..Default::default()
        });
        let opts = QueryOpts {
            use_start_timestamps: query_st,
            ..Default::default()
        };
        let q = eng
            .new_instant_query(
                queryable.clone(),
                Some(opts),
                "increase(metric[20s])",
                10_000,
            )
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let res = q.exec();
        assert!(res.error().is_none(), "{name}: {:?}", res.error());
        let vector = as_vector(res.value.unwrap_or(Value::Vector(Vec::new())));
        assert_eq!(1, vector.len(), "{name}");
        assert_eq!(expected, vector[0].f, "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestUnquotedUTF8NamesEvaluation
fn test_unquoted_utf8_names_evaluation() {
    let (_, queryable) = loaded(
        r#"load 1m
    {"http.server.requests", "service.name"="api", "resource.k8s.namespace"="system"} 0 60 120
    {"http.server.requests", "service.name"="web", "resource.k8s.namespace"="system"} 0 120 240
    service_info{"service.name"="api", "équipe"="infra"} 2 2 2
    service_info{"service.name"="web", "équipe"="frontend"} 3 3 3
    {"温度", "場所"="東京"} 10 20 30
    {"histogram.count"} 1 2 3
    {"target.info"} 4 5 6
    {"foo..bar."} 7 8 9
    a 1 1 1
    {"а"} 2 2 2
    {"ö"} 3 3 3
    {"ö"} 4 4 4
"#,
    );
    let eng = Engine::new(EngineOpts {
        max_samples: 10_000,
        timeout: Duration::from_secs(60),
        enable_unquoted_utf8_names: true,
        ..Default::default()
    });
    let cases = [
        (
            r#"http.server.requests{resource.k8s.namespace="system",service.name="api"}"#,
            r#"{"http.server.requests","resource.k8s.namespace"="system","service.name"="api"}"#,
        ),
        (r#"温度{場所="東京"}"#, r#"{"温度","場所"="東京"}"#),
        (
            "sum by (service.name) (http.server.requests)",
            r#"sum by ("service.name") ({"http.server.requests"})"#,
        ),
        (
            "sum without (service.name) (http.server.requests)",
            r#"sum without ("service.name") ({"http.server.requests"})"#,
        ),
        (
            r#"http.server.requests + on (service.name) group_left (équipe) service_info"#,
            r#"{"http.server.requests"} + on ("service.name") group_left ("équipe") service_info"#,
        ),
        (
            r#"service_info + on (service.name) group_right (équipe) http.server.requests"#,
            r#"service_info + on ("service.name") group_right ("équipe") {"http.server.requests"}"#,
        ),
        (
            "rate(http.server.requests[2m])",
            r#"rate({"http.server.requests"}[2m])"#,
        ),
        ("histogram.count", r#"{"histogram.count"}"#),
        ("target.info", r#"{"target.info"}"#),
        ("foo..bar.", r#"{"foo..bar."}"#),
        ("a or on (__name__) а", r#"{"a"} or on (__name__) {"а"}"#),
        (
            r#"ö or on (__name__) {"ö"}"#,
            r#"{"ö"} or on (__name__) {"ö"}"#,
        ),
    ];
    for (unquoted, quoted) in cases {
        let actual = instant(&eng, queryable.clone(), unquoted, 120_000);
        let expected = instant(&eng, queryable.clone(), quoted, 120_000);
        assert_eq!(expected, actual, "{unquoted}");
        assert!(!as_vector(actual).is_empty(), "{unquoted}");
        if unquoted == "a or on (__name__) а" || unquoted == r#"ö or on (__name__) {"ö"}"# {
            let vector = as_vector(instant(&eng, queryable.clone(), unquoted, 120_000));
            assert_eq!(2, vector.len(), "{unquoted}");
            assert_ne!(vector[0].f, vector[1].f, "{unquoted}");
        }
    }
}

#[test]
fn test_parser_options_helper() {
    let opts = mimir_promql::Options {
        enable_experimental_functions: true,
        enable_binop_fill_modifiers: true,
        enable_unquoted_utf8_names: true,
        functions: None,
    };
    let parser = PromQLParser::new(opts);
    let (expr, result) = parser.parse_expr("metric");
    result.unwrap_or_else(|e| panic!("{}", e.error_string()));
    assert!(expr.is_some());
}
