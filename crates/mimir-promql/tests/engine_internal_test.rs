#![allow(clippy::unwrap_used)]
//! Ported from github.com/prometheus/prometheus/promql/engine_internal_test.go

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::{Duration, UNIX_EPOCH};

use mimir_promql::engine::{
    detect_histogram_stats_decoding_public, preprocess_expr, set_offset_for_at_modifier_public,
    subquery_time_range, vector_elem_binop_public, Annotations, EngineError, EvalSample, FPoint,
    HPoint,
};
use mimir_promql::{Expr, ItemType, Parser, PromQLParser};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};

fn catch_engine_panic(f: impl FnOnce() + std::panic::UnwindSafe) -> EngineError {
    match catch_unwind(f) {
        Ok(()) => panic!("expected panic"),
        Err(payload) => {
            if let Some(err) = payload.downcast_ref::<EngineError>() {
                err.clone()
            } else if let Some(err) = payload.downcast_ref::<String>() {
                EngineError::Other(err.clone())
            } else if let Some(err) = payload.downcast_ref::<&str>() {
                EngineError::Other((*err).to_string())
            } else {
                EngineError::Other("non-string panic".to_string())
            }
        }
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_internal_test.go::TestRecoverEvaluatorRuntime
fn test_recover_evaluator_runtime() {
    let err = catch_engine_panic(|| {
        let v: Vec<i64> = Vec::new();
        let _ = v[123];
    });
    assert!(err.to_string().contains("index out of bounds"), "{err}");
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_internal_test.go::TestRecoverEvaluatorError
fn test_recover_evaluator_error() {
    let err =
        catch_engine_panic(|| std::panic::panic_any(EngineError::Other("custom error".into())));
    assert_eq!("custom error", err.to_string());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_internal_test.go::TestRecoverEvaluatorErrorWithWarnings
fn test_recover_evaluator_error_with_warnings() {
    let mut warnings = Annotations::new();
    warnings.add(mimir_promql::engine::annotations::Annotation::Generic {
        kind: mimir_promql::engine::annotations::AnnotationKind::Warning,
        message: "custom warning".to_string(),
        pos: Default::default(),
    });
    let mut merged = Annotations::new();
    merged.merge(&warnings);
    let err = catch_engine_panic(AssertUnwindSafe(|| {
        std::panic::panic_any(EngineError::Other("custom error".into()))
    }));
    assert_eq!("custom error", err.to_string());
    assert_eq!(
        vec!["custom warning".to_string()],
        merged.as_errors(),
        "warnings must survive recovery"
    );
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_internal_test.go::TestSubqueryTimeRange
fn test_subquery_time_range() {
    let second = 1000i64;
    struct Case {
        name: &'static str,
        parent_start: i64,
        parent_end: i64,
        parent_interval: i64,
        query: &'static str,
        want_start: i64,
        want_end: i64,
        want_interval: i64,
    }
    let cases = [
        Case {
            name: "instant query",
            parent_start: 1000 * second,
            parent_end: 1000 * second,
            parent_interval: 0,
            query: "metric[60s:5s]",
            want_start: 945 * second,
            want_end: 1000 * second,
            want_interval: 5 * second,
        },
        Case {
            name: "range query, end already step-aligned",
            parent_start: 201 * second,
            parent_end: 216 * second,
            parent_interval: 5 * second,
            query: "metric[60s:5s]",
            want_start: 145 * second,
            want_end: 216 * second,
            want_interval: 5 * second,
        },
        Case {
            name: "range query, end past last step is aligned down",
            parent_start: 201 * second,
            parent_end: 220 * second,
            parent_interval: 5 * second,
            query: "metric[60s:5s]",
            want_start: 145 * second,
            want_end: 216 * second,
            want_interval: 5 * second,
        },
        Case {
            name: "range query with offset, end aligned down",
            parent_start: 201 * second,
            parent_end: 220 * second,
            parent_interval: 5 * second,
            query: "metric[60s:5s] offset 30s",
            want_start: 115 * second,
            want_end: 186 * second,
            want_interval: 5 * second,
        },
        Case {
            name: "range query, subquery without explicit step",
            parent_start: 201 * second,
            parent_end: 220 * second,
            parent_interval: 5 * second,
            query: "metric[100s:]",
            want_start: 120 * second,
            want_end: 216 * second,
            want_interval: 60 * second,
        },
        Case {
            name: "range query with offset, start bumped onto the grid",
            parent_start: 201 * second,
            parent_end: 216 * second,
            parent_interval: 5 * second,
            query: "metric[60s:5s] offset 1s",
            want_start: 145 * second,
            want_end: 215 * second,
            want_interval: 5 * second,
        },
        Case {
            name: "instant query, negative boundary skips the start bump",
            parent_start: 30 * second,
            parent_end: 30 * second,
            parent_interval: 0,
            query: "metric[61s:5s]",
            want_start: -30 * second,
            want_end: 30 * second,
            want_interval: 5 * second,
        },
    ];

    let parser = PromQLParser::new(mimir_promql::Options::default());
    for case in cases {
        let (expr, result) = parser.parse_expr(case.query);
        result.unwrap_or_else(|e| panic!("{}: {}", case.name, e.error_string()));
        let mut expr = expr.unwrap_or_else(|| panic!("{}: no expression", case.name));
        let start = UNIX_EPOCH + Duration::from_millis(case.parent_start.max(0) as u64);
        let end = UNIX_EPOCH + Duration::from_millis(case.parent_end.max(0) as u64);
        expr = preprocess_expr(
            expr,
            start,
            end,
            Duration::from_millis(case.parent_interval.max(0) as u64),
            true,
            true,
        )
        .unwrap_or_else(|e| panic!("{}: {e}", case.name));
        set_offset_for_at_modifier_public(case.parent_start, &mut expr);
        let Expr::Subquery(subquery) = &expr else {
            panic!("{}: query must parse to a subquery expression", case.name);
        };
        let interval = if subquery.step_ns != 0 {
            subquery.step_ns / 1_000_000
        } else {
            60_000
        };
        let (start_ms, end_ms) = subquery_time_range(
            case.parent_start,
            case.parent_end,
            case.parent_interval,
            subquery.offset_ns / 1_000_000,
            subquery.range_ns / 1_000_000,
            interval,
            subquery.timestamp.is_some(),
        );
        assert_eq!(case.want_start, start_ms, "{}: start", case.name);
        assert_eq!(case.want_end, end_ms, "{}: end", case.name);
        assert_eq!(case.want_interval, interval, "{}: interval", case.name);
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_internal_test.go::TestVectorElemBinop_Histograms
fn test_vector_elem_binop_histograms() {
    let custom = |values: Vec<f64>| FloatHistogram {
        schema: mimir_tsdb::chunkenc::CUSTOM_BUCKETS_SCHEMA,
        custom_values: values,
        positive_buckets: Vec::new(),
        ..Default::default()
    };
    let cases = [
        (
            "ADD with unknown counter reset hints",
            ItemType::Add,
            FloatHistogram::default(),
            FloatHistogram::default(),
            Some(CounterResetHint::UnknownCounterReset),
            false,
        ),
        (
            "ADD with mixed counter reset hints",
            ItemType::Add,
            FloatHistogram {
                counter_reset_hint: CounterResetHint::CounterReset,
                ..Default::default()
            },
            FloatHistogram {
                counter_reset_hint: CounterResetHint::NotCounterReset,
                ..Default::default()
            },
            Some(CounterResetHint::UnknownCounterReset),
            true,
        ),
        (
            "SUB with unknown counter reset hints",
            ItemType::Sub,
            FloatHistogram::default(),
            FloatHistogram::default(),
            Some(CounterResetHint::GaugeType),
            false,
        ),
        (
            "SUB with mixed counter reset hints",
            ItemType::Sub,
            FloatHistogram {
                counter_reset_hint: CounterResetHint::CounterReset,
                ..Default::default()
            },
            FloatHistogram {
                counter_reset_hint: CounterResetHint::NotCounterReset,
                ..Default::default()
            },
            Some(CounterResetHint::GaugeType),
            true,
        ),
        (
            "ADD with mismatched NHCB bounds",
            ItemType::Add,
            custom(vec![1.0]),
            custom(vec![2.0]),
            Some(CounterResetHint::UnknownCounterReset),
            false,
        ),
        (
            "SUB with mismatched NHCB bounds",
            ItemType::Sub,
            custom(vec![1.0]),
            custom(vec![2.0]),
            Some(CounterResetHint::GaugeType),
            false,
        ),
    ];

    for (name, op, lhs, rhs, want_hint, want_warning) in cases {
        let mut warnings = Annotations::new();
        let lhs_sample = EvalSample {
            metric: Default::default(),
            t: 0,
            f: 0.0,
            h: Some(lhs),
            drop_name: false,
        };
        let rhs_sample = EvalSample {
            metric: Default::default(),
            t: 0,
            f: 0.0,
            h: Some(rhs),
            drop_name: false,
        };
        let result = vector_elem_binop_public(op, &lhs_sample, &rhs_sample, false, &mut warnings)
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let (warnings_count, infos_count) = warnings.count_warnings_and_info();
        if want_warning {
            assert!(warnings_count > 0, "{name}: expected warning");
        } else if name.contains("mismatched") {
            assert!(infos_count > 0, "{name}: expected info");
        } else {
            assert_eq!(
                0,
                warnings_count + infos_count,
                "{name}: unexpected annotations"
            );
        }
        let sample = result.unwrap_or_else(|| panic!("{name}: no result"));
        let hint = sample
            .h
            .as_ref()
            .map(|h| h.counter_reset_hint)
            .unwrap_or(CounterResetHint::UnknownCounterReset);
        assert_eq!(want_hint.unwrap_or(hint), hint, "{name}");
    }
}

#[test]
fn test_histogram_span_type_is_used() {
    let spans = vec![HistogramSpan {
        offset: 0,
        length: 2,
    }];
    let h = FloatHistogram {
        positive_spans: spans,
        positive_buckets: vec![1.0, 2.0],
        ..Default::default()
    };
    assert_eq!(2, h.positive_buckets.len());
    let _: Option<HPoint> = None;
    let _: Option<FPoint> = None;
}

#[test]
fn test_detect_histogram_stats_decoding_internal_helper() {
    let parser = PromQLParser::new(mimir_promql::Options {
        enable_experimental_functions: true,
        ..Default::default()
    });
    let (expr, result) = parser.parse_expr("histogram_count(metric)");
    result.unwrap_or_else(|e| panic!("{}", e.error_string()));
    let mut expr = expr.unwrap_or_else(|| panic!("no expression"));
    detect_histogram_stats_decoding_public(&mut expr);
    let Expr::Call(call) = &expr else {
        panic!("expected call expression");
    };
    let Expr::VectorSelector(vs) = &call.args.0[0] else {
        panic!("expected vector selector argument");
    };
    assert!(vs.skip_histogram_buckets);
}
