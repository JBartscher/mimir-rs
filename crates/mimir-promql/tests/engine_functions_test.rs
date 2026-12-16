#![allow(clippy::unwrap_used)]
#![allow(dead_code)]
//! Ported from github.com/prometheus/prometheus/promql/functions_test.go

mod engine_test_support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use engine_test_support::{build_queryable, test_engine, LoadedSeries};
use mimir_promql::engine::storage::Sample;
use mimir_promql::engine::{Engine, EngineOpts, Queryable, Value};
use mimir_promql::FUNCTIONS;
use mimir_tsdb::chunkenc::{FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::Labels;

fn instant_vector(
    engine: &Engine,
    queryable: Arc<dyn Queryable>,
    expr: &str,
    ts_ms: i64,
) -> Vec<(Labels, f64)> {
    instant_vector_result(engine, queryable, expr, ts_ms).0
}

fn instant_vector_result(
    engine: &Engine,
    queryable: Arc<dyn Queryable>,
    expr: &str,
    ts_ms: i64,
) -> (Vec<(Labels, f64)>, usize, usize) {
    let query = engine
        .new_instant_query(queryable, None, expr, ts_ms)
        .unwrap();
    let result = query.exec();
    assert!(
        result.error().is_none(),
        "query {expr:?} failed: {:?}",
        result.error()
    );
    let Some(Value::Vector(vector)) = result.value else {
        panic!("query {expr:?} did not return a vector");
    };
    let (warning_count, info_count) = result.warnings.count_warnings_and_info();
    (
        vector
            .into_iter()
            .map(|sample| (sample.metric, sample.f))
            .collect(),
        warning_count,
        info_count,
    )
}

fn generate_test_float_histogram(i: i64) -> FloatHistogram {
    FloatHistogram {
        count: 12.0 + (i * 9) as f64,
        zero_count: 2.0 + i as f64,
        zero_threshold: 0.001,
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![
            (i + 1) as f64,
            (i + 2) as f64,
            (i + 1) as f64,
            (i + 1) as f64,
        ],
        negative_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![
            (i + 1) as f64,
            (i + 2) as f64,
            (i + 1) as f64,
            (i + 1) as f64,
        ],
        ..Default::default()
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_test.go::TestDeriv
fn test_deriv() {
    // https://github.com/prometheus/prometheus/issues/2674#issuecomment-315439393
    // This requires more precision than the usual test system offers, so we test it by hand.
    let metric = Labels::from_strings(&["__name__", "foo"]);
    let start = 1_493_712_816_939i64;
    let interval = 30 * 1000;
    let mut samples = Vec::new();
    for i in 0..15i64 {
        // Introduce some timestamp jitter to test 0 slope case.
        // https://github.com/prometheus/prometheus/issues/7180
        let jitter = 12 * i % 2;
        samples.push(Sample {
            t: start + interval * i + jitter,
            st: 0,
            f: 1.0,
            h: None,
            fh: None,
        });
    }
    let queryable = build_queryable(&[LoadedSeries { metric, samples }]);
    let engine = test_engine();
    let result = instant_vector(&engine, queryable, "deriv(foo[30m])", 1_493_712_846_939);
    assert_eq!(1, result.len(), "Expected 1 result, got {}", result.len());
    assert_eq!(
        0.0, result[0].1,
        "Expected 0.0 as value, got {}",
        result[0].1
    );
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_test.go::TestTsOfLastOverTimeBeforeEpoch
fn test_ts_of_last_over_time_before_epoch() {
    let series = vec![
        LoadedSeries {
            metric: Labels::from_strings(&["__name__", "float_metric"]),
            samples: vec![Sample {
                t: -1000,
                st: 0,
                f: 1.0,
                h: None,
                fh: None,
            }],
        },
        LoadedSeries {
            metric: Labels::from_strings(&["__name__", "histogram_metric"]),
            samples: vec![Sample {
                t: -1000,
                st: 0,
                f: 0.0,
                h: None,
                fh: Some(generate_test_float_histogram(0)),
            }],
        },
    ];
    let queryable = build_queryable(&series);
    let engine = test_engine();
    for metric in ["float_metric", "histogram_metric"] {
        let expr = format!("ts_of_last_over_time({metric}[1s])");
        let result = instant_vector(&engine, queryable.clone(), &expr, -1000);
        assert_eq!(1, result.len(), "{metric}");
        assert_eq!(-1.0, result[0].1, "{metric}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_test.go::TestFunctionList
fn test_function_list() {
    // Test that Functions and parser.Functions list the same functions.
    let parser_functions: BTreeSet<&str> = FUNCTIONS.keys().copied().collect();
    let promql_functions: BTreeSet<&str> =
        mimir_promql::engine::functions::function_names().collect();

    for name in &promql_functions {
        assert!(
            parser_functions.contains(name),
            "function {name} exists in promql package, but not in parser package"
        );
    }
    for name in &parser_functions {
        assert!(
            promql_functions.contains(name),
            "function {name} exists in parser package, but not in promql package"
        );
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_test.go::TestStartTimestampOutputWhenUseStartTimestampIsDisabled
fn test_start_timestamp_output_when_use_start_timestamp_is_disabled() {
    let mut series = Vec::new();
    for i in 0..5i64 {
        let metric = Labels::from_strings(&["__name__", "some_series", "case", &i.to_string()]);
        let ts = i * 1000;
        let st = ts - i * 100;
        series.push(LoadedSeries {
            metric,
            samples: vec![Sample {
                t: ts,
                st,
                f: 0.0,
                h: None,
                fh: None,
            }],
        });
    }
    let queryable = build_queryable(&series);

    for (name, use_start_timestamps, expected) in [
        (
            "use-start-timestamps enabled",
            true,
            vec![0.0, 0.9, 1.8, 2.7, 3.6],
        ),
        ("use-start-timestamps disabled", false, vec![]),
    ] {
        let engine = Engine::new(EngineOpts {
            max_samples: 10_000,
            use_start_timestamps,
            enable_experimental_functions: true,
            ..EngineOpts::default()
        });
        let query = engine
            .new_instant_query(
                queryable.clone(),
                None,
                "start_timestamp(some_series)",
                5000,
            )
            .unwrap();
        let result = query.exec();
        assert!(result.error().is_none(), "{name}: {:?}", result.error());
        let Some(Value::Vector(vector)) = result.value else {
            panic!("query did not return a vector");
        };
        assert_eq!(expected.len(), vector.len(), "{name}");
        let mut values: Vec<f64> = vector.into_iter().map(|sample| sample.f).collect();
        values.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(expected, values, "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_test.go::TestQuantileInterpolationPreservesExactValues
fn test_quantile_interpolation_preserves_exact_values() {
    struct TestCase {
        name: &'static str,
        values: [f64; 2],
        want: f64,
        constant: bool,
    }

    let smallest_subnormal = f64::from_bits(1);
    let largest_subnormal = f64::from_bits((1u64 << 52) - 1);
    let smallest_normal = f64::from_bits(1u64 << 52);
    let negative_zero = f64::from_bits(1u64 << 63);
    let max_float = f64::MAX;
    let previous_max_float = f64::from_bits(f64::MAX.to_bits() - 1);

    let test_cases = [
        TestCase {
            name: "smallest positive subnormal",
            values: [smallest_subnormal, smallest_subnormal],
            want: smallest_subnormal,
            constant: true,
        },
        TestCase {
            name: "three positive subnormal units",
            values: [f64::from_bits(3), f64::from_bits(3)],
            want: f64::from_bits(3),
            constant: true,
        },
        TestCase {
            name: "smallest negative subnormal",
            values: [-smallest_subnormal, -smallest_subnormal],
            want: -smallest_subnormal,
            constant: true,
        },
        TestCase {
            name: "three negative subnormal units",
            values: [-f64::from_bits(3), -f64::from_bits(3)],
            want: -f64::from_bits(3),
            constant: true,
        },
        TestCase {
            name: "largest positive subnormal",
            values: [largest_subnormal, largest_subnormal],
            want: largest_subnormal,
            constant: true,
        },
        TestCase {
            name: "largest negative subnormal",
            values: [-largest_subnormal, -largest_subnormal],
            want: -largest_subnormal,
            constant: true,
        },
        TestCase {
            name: "smallest positive normal",
            values: [smallest_normal, smallest_normal],
            want: smallest_normal,
            constant: true,
        },
        TestCase {
            name: "smallest negative normal",
            values: [-smallest_normal, -smallest_normal],
            want: -smallest_normal,
            constant: true,
        },
        TestCase {
            name: "ordinary normal",
            values: [3.0, 3.0],
            want: 3.0,
            constant: true,
        },
        TestCase {
            name: "positive zero",
            values: [0.0, 0.0],
            want: 0.0,
            constant: true,
        },
        TestCase {
            name: "negative zero",
            values: [negative_zero, negative_zero],
            want: negative_zero,
            constant: true,
        },
        TestCase {
            name: "mixed signed zero",
            values: [negative_zero, 0.0],
            want: 0.0,
            constant: false,
        },
        TestCase {
            name: "equal positive infinity",
            values: [f64::INFINITY, f64::INFINITY],
            want: f64::INFINITY,
            constant: false,
        },
        TestCase {
            name: "equal negative infinity",
            values: [f64::NEG_INFINITY, f64::NEG_INFINITY],
            want: f64::NEG_INFINITY,
            constant: false,
        },
        TestCase {
            name: "mixed infinities",
            values: [f64::NEG_INFINITY, f64::INFINITY],
            want: f64::NAN,
            constant: false,
        },
        TestCase {
            name: "equal NaNs",
            values: [f64::NAN, f64::NAN],
            want: f64::NAN,
            constant: false,
        },
        TestCase {
            name: "NaN and finite value",
            values: [f64::NAN, 1.0],
            want: f64::NAN,
            constant: false,
        },
        TestCase {
            name: "opposite finite extremes",
            values: [-max_float, max_float],
            want: 0.0,
            constant: false,
        },
        TestCase {
            name: "adjacent finite values near maximum",
            values: [previous_max_float, max_float],
            want: previous_max_float,
            constant: false,
        },
    ];

    let mut series = Vec::new();
    for tc in &test_cases {
        let scope = if tc.constant { "constants" } else { "controls" };
        let range_metric = Labels::from_strings(&[
            "__name__",
            "quantile_range",
            "case",
            tc.name,
            "scope",
            scope,
        ]);
        let mut range_samples = Vec::new();
        for (i, value) in tc.values.iter().enumerate() {
            range_samples.push(Sample {
                t: i as i64 * 1000,
                st: 0,
                f: *value,
                h: None,
                fh: None,
            });
            series.push(LoadedSeries {
                metric: Labels::from_strings(&[
                    "__name__",
                    "quantile_aggregation",
                    "case",
                    tc.name,
                    "scope",
                    scope,
                    "replica",
                    &i.to_string(),
                ]),
                samples: vec![Sample {
                    t: 1000,
                    st: 0,
                    f: *value,
                    h: None,
                    fh: None,
                }],
            });
        }
        series.push(LoadedSeries {
            metric: range_metric,
            samples: range_samples,
        });
    }
    let queryable = build_queryable(&series);
    let engine = test_engine();

    fn check_query(
        engine: &Engine,
        queryable: Arc<dyn Queryable>,
        expr: &str,
        expected: &BTreeMap<&str, f64>,
        warning: bool,
    ) {
        let (result, warnings, _) = instant_vector_result(engine, queryable, expr, 1000);
        assert_eq!(warning, warnings > 0, "query {expr:?} warnings");
        assert_eq!(expected.len(), result.len(), "query {expr:?}");
        let mut seen = BTreeSet::new();
        for (metric, value) in result {
            let name = metric.get("case");
            let want = *expected
                .get(name)
                .unwrap_or_else(|| panic!("unexpected result for case {name:?}"));
            assert!(
                seen.insert(name.to_string()),
                "duplicate result for case {name:?}"
            );
            if want.is_nan() {
                assert!(value.is_nan(), "case {name:?}: expected NaN, got {value}");
                continue;
            }
            assert_eq!(
                want.to_bits(),
                value.to_bits(),
                "case {name:?}: expected {} ({:#x}), got {} ({:#x})",
                want,
                want.to_bits(),
                value,
                value.to_bits()
            );
        }
        assert_eq!(seen.len(), expected.len());
    }

    let constant_values: BTreeMap<&str, f64> = test_cases
        .iter()
        .filter(|tc| tc.constant)
        .map(|tc| (tc.name, tc.want))
        .collect();
    let all_values: BTreeMap<&str, f64> = test_cases.iter().map(|tc| (tc.name, tc.want)).collect();
    let ordinary_values = BTreeMap::from([("ordinary normal", 3.0)]);
    check_query(
        &engine,
        queryable.clone(),
        "quantile_over_time(0.2, quantile_range{case=\"ordinary normal\"}[2s])",
        &ordinary_values,
        false,
    );
    check_query(
        &engine,
        queryable.clone(),
        "quantile by (case) (0.2, quantile_aggregation{case=\"ordinary normal\"})",
        &ordinary_values,
        false,
    );

    for q in ["0.25", "0.5", "0.75"] {
        check_query(
            &engine,
            queryable.clone(),
            &format!("quantile_over_time({q}, quantile_range{{scope=\"constants\"}}[2s])"),
            &constant_values,
            false,
        );
        check_query(
            &engine,
            queryable.clone(),
            &format!("quantile by (case) ({q}, quantile_aggregation{{scope=\"constants\"}})"),
            &constant_values,
            false,
        );
    }
    check_query(
        &engine,
        queryable.clone(),
        "quantile_over_time(0.5, quantile_range[2s])",
        &all_values,
        false,
    );
    check_query(
        &engine,
        queryable.clone(),
        "quantile by (case) (0.5, quantile_aggregation)",
        &all_values,
        false,
    );

    for (q, want) in [
        ("NaN", f64::NAN),
        ("-1", f64::NEG_INFINITY),
        ("2", f64::INFINITY),
    ] {
        let expected = BTreeMap::from([("smallest positive subnormal", want)]);
        check_query(
            &engine,
            queryable.clone(),
            &format!(
                "quantile_over_time({q}, quantile_range{{case=\"smallest positive subnormal\"}}[2s])"
            ),
            &expected,
            true,
        );
        check_query(
            &engine,
            queryable.clone(),
            &format!(
                "quantile by (case) ({q}, quantile_aggregation{{case=\"smallest positive subnormal\"}})"
            ),
            &expected,
            true,
        );
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_test.go::TestMADOverTimeUsesExactSubnormalMedian
fn test_mad_over_time_uses_exact_subnormal_median() {
    let metric = Labels::from_strings(&["__name__", "metric"]);
    let samples = [0.0, 0.0, f64::from_bits(2), f64::from_bits(2)]
        .into_iter()
        .enumerate()
        .map(|(i, value)| Sample {
            t: i as i64 * 1000,
            st: 0,
            f: value,
            h: None,
            fh: None,
        })
        .collect();
    let queryable = build_queryable(&[LoadedSeries { metric, samples }]);
    let engine = test_engine();
    let (result, warnings, _) =
        instant_vector_result(&engine, queryable, "mad_over_time(metric[4s])", 3000);
    assert_eq!(0, warnings);
    assert_eq!(1, result.len());
    assert_eq!(f64::from_bits(1).to_bits(), result[0].1.to_bits());
}
