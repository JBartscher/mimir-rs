#![allow(clippy::unwrap_used)]
//! Native histogram engine tests from upstream engine_test.go.

mod engine_unit_support;

use std::time::{Duration, UNIX_EPOCH};

use mimir_promql::engine::storage::{Queryable, Series, StaticSeries};
use mimir_promql::engine::{Engine, EngineOpts, Value};
use mimir_promql::labels::Labels;
use mimir_promql::{inspect, Expr, Options, Parser, PromQLParser};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};

fn normalized_histogram(h: &FloatHistogram) -> FloatHistogram {
    let mut h = h.clone();
    h.counter_reset_hint = CounterResetHint::UnknownCounterReset;
    if h.schema == 0 {
        h.schema = 1;
    }
    h
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestDetectHistogramStatsDecoding
fn test_detect_histogram_stats_decoding() {
    let parser = PromQLParser::new(Options {
        enable_experimental_functions: true,
        ..Options::default()
    });
    let cases = [
        ("metric", false),
        ("histogram_count(metric)", true),
        ("histogram_sum(metric)", true),
        ("histogram_avg(metric)", true),
        ("histogram_count(rate(metric[1m]))", true),
        ("histogram_count(sum(rate(metric[1m])))", true),
        ("histogram_quantile(0.9, metric)", false),
        ("histogram_fraction(0, 0.5, metric)", false),
        ("timestamp(metric)", true),
        ("start_timestamp(metric)", true),
        ("absent(metric)", true),
        ("histogram_stddev(metric)", false),
        ("histogram_stdvar(metric)", false),
        ("timestamp(histogram_stddev(metric))", false),
        ("timestamp(histogram_stdvar(metric))", false),
        ("histogram_count(last_over_time(metric[5m:1m]))", false),
        ("histogram_count(metric == other)", false),
        ("timestamp(metric != other)", false),
        ("absent(metric == other)", false),
        ("histogram_count(metric + other)", true),
        ("timestamp(changes(metric[5m]))", false),
        ("timestamp(count_values(\"value\", metric))", false),
    ];
    for (expr, expected) in cases {
        let (parsed, err) = parser.parse_expr(expr);
        err.unwrap_or_else(|e| panic!("{expr:?}: {e}"));
        let expr = mimir_promql::engine::preprocess_expr(
            parsed.unwrap(),
            UNIX_EPOCH + Duration::from_secs(1000),
            UNIX_EPOCH + Duration::from_secs(9999),
            Duration::ZERO,
            true,
            true,
        )
        .unwrap_or_else(|e| panic!("{expr:?}: {e}"));
        let mut selectors = 0usize;
        inspect(&expr, |node, _| {
            if let Expr::VectorSelector(vs) = node {
                selectors += 1;
                assert_eq!(
                    expected, vs.skip_histogram_buckets,
                    "error on input {expr:?}"
                );
            }
            Ok(())
        });
        assert!(selectors > 0, "{expr:?}");
    }
}

fn copy_regression_queryable() -> std::sync::Arc<dyn Queryable> {
    let plain = |buckets: Vec<f64>| FloatHistogram {
        schema: 1,
        count: 4.0,
        sum: 4.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: buckets,
        ..Default::default()
    };
    let mut second = plain(vec![3.0, 3.0]);
    second.count = 6.0;
    second.sum = 6.0;
    let mut third = FloatHistogram {
        schema: 1,
        count: 1.0,
        sum: 1.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![1.0],
        ..Default::default()
    };
    third.counter_reset_hint = CounterResetHint::UnknownCounterReset;
    let series = vec![Box::new(mimir_promql::engine::StorageSeries::from_points(
        Labels::from_strings(&["__name__", "histogram"]),
        &[],
        &[
            (0, plain(vec![2.0, 2.0])),
            (60_000, second),
            (120_000, third),
        ],
    )) as Box<dyn Series>];
    std::sync::Arc::new(StaticSeries::new(series))
}

fn assert_histograms_equal(expected: &[FloatHistogram], actual: &[mimir_promql::engine::HPoint]) {
    assert_eq!(expected.len(), actual.len());
    for (expected, actual) in expected.iter().zip(actual) {
        assert!(
            normalized_histogram(expected).prom_equals(&normalized_histogram(&actual.h)),
            "{expected:?} != {:?}",
            actual.h
        );
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestHistogramCopyFromIteratorRegression
fn test_histogram_copy_from_iterator_regression() {
    let engine = Engine::new(EngineOpts::default());
    let queryable = copy_regression_queryable();
    let q = engine
        .new_range_query(
            queryable.clone(),
            None,
            "increase(histogram[90s])",
            0,
            60_000,
            60_000,
        )
        .unwrap();
    let res = q.exec();
    assert!(res.error().is_none(), "{:?}", res.error());
    let Value::Matrix(matrix) = res.value.unwrap() else {
        panic!("expected matrix")
    };
    assert_eq!(1, matrix.len());
    assert!(matrix[0].floats.is_empty());
    assert_histograms_equal(
        &[FloatHistogram {
            count: 3.0,
            sum: 3.0,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 2,
            }],
            positive_buckets: vec![1.5, 1.5],
            ..Default::default()
        }],
        &matrix[0].histograms,
    );

    let q = engine
        .new_instant_query(queryable, None, "histogram[61s]", 120_000)
        .unwrap();
    let res = q.exec();
    assert!(res.error().is_none(), "{:?}", res.error());
    let Value::Matrix(matrix) = res.value.unwrap() else {
        panic!("expected matrix")
    };
    assert_eq!(1, matrix.len());
    assert!(matrix[0].floats.is_empty());
    assert_histograms_equal(
        &[
            FloatHistogram {
                count: 6.0,
                sum: 6.0,
                positive_spans: vec![HistogramSpan {
                    offset: 0,
                    length: 2,
                }],
                positive_buckets: vec![3.0, 3.0],
                ..Default::default()
            },
            FloatHistogram {
                count: 1.0,
                sum: 1.0,
                positive_spans: vec![HistogramSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_buckets: vec![1.0],
                ..Default::default()
            },
        ],
        &matrix[0].histograms,
    );
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestHistogramRateWithFloatStaleness
fn test_histogram_rate_with_float_staleness() {
    let h1 = mimir_tsdb::chunkenc::Histogram {
        schema: 2,
        count: 10,
        sum: 100.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![100],
        ..Default::default()
    };
    let h2 = mimir_tsdb::chunkenc::Histogram {
        schema: 2,
        ..Default::default()
    };
    let stale = f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS);
    let sample = |t, f, h| mimir_promql::engine::storage::Sample {
        t,
        st: 0,
        f,
        h,
        fh: None,
    };
    let series = mimir_promql::engine::StorageSeries::new(
        Labels::from_strings(&["__name__", "foo"]),
        vec![
            sample(0, 0.0, Some(h1.clone())),
            sample(10_000, 0.0, Some(h1)),
            sample(20_000, stale, None),
            sample(30_000, 0.0, Some(h2.clone())),
            sample(40_000, 0.0, Some(h2)),
        ],
    );
    let queryable: std::sync::Arc<dyn Queryable> =
        std::sync::Arc::new(StaticSeries::new(vec![Box::new(series)]));
    let engine = Engine::new(EngineOpts::default());
    let q = engine
        .new_instant_query(queryable, None, "rate(foo[40s])", 45_000)
        .unwrap();
    let res = q.exec();
    assert!(res.error().is_none(), "{:?}", res.error());
    let Value::Vector(vector) = res.value.unwrap() else {
        panic!("expected vector")
    };
    assert_eq!(1, vector.len());
    let h = vector[0].h.as_ref().expect("expected histogram");
    assert_eq!(0.0, h.count);
    assert_eq!(0.0, h.sum);
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestHistogram_CounterResetHint
fn test_histogram_counter_reset_hint() {
    let (_, queryable) = engine_unit_support::loaded(
        "load 2m
  test_histogram {{count:0}}+{{count:1}}x4
",
    );
    let engine = Engine::new(EngineOpts::default());
    let cases = [
        (
            "adding histograms",
            "test_histogram + test_histogram",
            CounterResetHint::NotCounterReset,
        ),
        (
            "subtraction",
            "test_histogram - test_histogram",
            CounterResetHint::GaugeType,
        ),
        (
            "negated addition",
            "test_histogram + (-test_histogram)",
            CounterResetHint::GaugeType,
        ),
        (
            "negated subtraction",
            "test_histogram - (-test_histogram)",
            CounterResetHint::GaugeType,
        ),
        (
            "unary negation",
            "-test_histogram",
            CounterResetHint::GaugeType,
        ),
        (
            "repeated unary negation",
            "-(-test_histogram)",
            CounterResetHint::GaugeType,
        ),
        (
            "multiplication",
            "2 * test_histogram",
            CounterResetHint::NotCounterReset,
        ),
        (
            "negative multiplication",
            "-1 * test_histogram",
            CounterResetHint::GaugeType,
        ),
        (
            "division",
            "test_histogram / 2",
            CounterResetHint::NotCounterReset,
        ),
        (
            "negative division",
            "test_histogram / -1",
            CounterResetHint::GaugeType,
        ),
        (
            "equality (not counter reset)",
            "test_histogram == test_histogram",
            CounterResetHint::NotCounterReset,
        ),
        (
            "equality (gauge)",
            "-test_histogram == -test_histogram",
            CounterResetHint::GaugeType,
        ),
        (
            "unequality (not counter reset)",
            "test_histogram != -test_histogram",
            CounterResetHint::NotCounterReset,
        ),
        (
            "unequality (gauge)",
            "-test_histogram != test_histogram",
            CounterResetHint::GaugeType,
        ),
    ];
    for (name, query, want) in cases {
        let value = engine_unit_support::instant(&engine, queryable.clone(), query, 120_000);
        let Value::Vector(vector) = value else {
            panic!("{name}: expected vector")
        };
        assert_eq!(1, vector.len(), "{name}");
        let h = vector[0]
            .h
            .as_ref()
            .unwrap_or_else(|| panic!("{name}: expected histogram"));
        assert_eq!(want, h.counter_reset_hint, "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestInvalidHistogramBucketLayoutFailsQuery
fn test_invalid_histogram_bucket_layout_fails_query() {
    let invalid = FloatHistogram {
        counter_reset_hint: CounterResetHint::GaugeType,
        schema: 1,
        count: 5.0,
        sum: 10.0,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 1,
            },
            HistogramSpan {
                offset: -2,
                length: 1,
            },
        ],
        positive_buckets: vec![2.0, 3.0],
        ..Default::default()
    };
    let valid = FloatHistogram {
        counter_reset_hint: CounterResetHint::GaugeType,
        schema: 0,
        count: 5.0,
        sum: 10.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![2.0, 3.0],
        ..Default::default()
    };
    let counter = |h: &FloatHistogram| {
        let mut h = h.clone();
        h.counter_reset_hint = CounterResetHint::UnknownCounterReset;
        h
    };
    let series = |name: &str, points: &[(i64, FloatHistogram)]| {
        let mut samples = Vec::new();
        for (t, h) in points {
            samples.push(mimir_promql::engine::storage::Sample {
                t: *t,
                st: 0,
                f: 0.0,
                h: None,
                fh: Some(h.clone()),
            });
        }
        Box::new(mimir_promql::engine::StorageSeries::new(
            Labels::from_strings(&["__name__", name]),
            samples,
        )) as Box<dyn mimir_promql::engine::StorageSeriesTrait>
    };
    let queryable: std::sync::Arc<dyn Queryable> = std::sync::Arc::new(StaticSeries::new(vec![
        series("invalid_higher_schema", &[(60_000, invalid.clone())]),
        series("valid_lower_schema", &[(60_000, valid.clone())]),
        series(
            "schema_increase",
            &[(0, valid.clone()), (60_000, invalid.clone())],
        ),
        series(
            "counter_schema_increase",
            &[
                (0, counter(&valid)),
                (30_000, counter(&valid)),
                (60_000, counter(&invalid)),
            ],
        ),
        series(
            "schema_decrease",
            &[(30_000, invalid.clone()), (60_000, valid.clone())],
        ),
    ]));
    let engine = Engine::new(EngineOpts::default());
    let exprs = [
        "invalid_higher_schema + valid_lower_schema",
        "valid_lower_schema + invalid_higher_schema",
        "invalid_higher_schema - valid_lower_schema",
        "valid_lower_schema - invalid_higher_schema",
        "rate(counter_schema_increase[2m])",
        "increase(counter_schema_increase[2m])",
        "delta(schema_increase[2m])",
        "idelta(schema_increase[2m])",
        "delta(schema_decrease[2m])",
        "idelta(schema_decrease[2m])",
        "rate(counter_schema_increase[2m] anchored)",
        "increase(counter_schema_increase[2m] anchored)",
        "delta(schema_increase[30s] anchored)",
        "schema_increase offset 30s smoothed",
        "delta(schema_increase[30s] smoothed)",
        "delta(schema_increase[30s] offset 30s smoothed)",
    ];
    for expr in exprs {
        let msg = match engine.new_instant_query(queryable.clone(), None, expr, 60_000) {
            Err(e) => e.to_string(),
            Ok(q) => {
                let res = q.exec();
                match res.error() {
                    Some(e) => e.to_string(),
                    None => panic!(
                        "{expr}: expected query error containing 'histogram has a span whose offset is negative', got value {:?}",
                        res.value
                    ),
                }
            }
        };
        assert!(
            msg.contains("histogram has a span whose offset is negative"),
            "{expr}: unexpected query error: {msg}"
        );
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestInconsistentHistogramCount
fn test_inconsistent_histogram_count() {
    let unique = format!(
        "mimir-promql-inconsistent-histogram-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&dir).unwrap();
    let head = std::sync::Arc::new(
        mimir_tsdb::head::Head::open(&dir, mimir_tsdb::head::HeadOptions::default(), i64::MIN)
            .unwrap(),
    );
    let mut app = head.appender();
    let mint = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        - 3_600_000;
    let step = 15_000;
    let mut maxt = mint;
    let histograms = [
        mimir_tsdb::chunkenc::Histogram {
            count: 2,
            sum: 100.0,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![2],
            ..Default::default()
        },
        mimir_tsdb::chunkenc::Histogram {
            count: 4,
            sum: 200.0,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![4],
            ..Default::default()
        },
        mimir_tsdb::chunkenc::Histogram::default(),
    ];
    for (i, h) in histograms.into_iter().enumerate() {
        maxt = mint + step * i as i64;
        app.append_histogram(None, &[("__name__", "series_1")], 0, maxt, h)
            .unwrap();
    }
    app.commit().unwrap();

    let queryable: std::sync::Arc<dyn Queryable> = std::sync::Arc::new(
        mimir_promql::engine::TsdbQueryable::new(Some(head), Vec::new()),
    );
    let engine = Engine::new(EngineOpts {
        max_samples: 1_000_000,
        timeout: Duration::from_secs(10),
        lookback_delta: Duration::from_secs(300),
        ..EngineOpts::default()
    });
    let Value::Vector(vector) =
        engine_unit_support::instant(&engine, queryable.clone(), "(rate(series_1[1m]))", maxt)
    else {
        panic!("expected vector")
    };
    assert_eq!(1, vector.len());
    let h = vector[0].h.as_ref().expect("expected histogram");
    assert!(h.count > 0.0);
    let count_from_histogram = h.count;

    let Value::Vector(vector) = engine_unit_support::instant(
        &engine,
        queryable,
        "histogram_count((rate(series_1[1m])))",
        maxt,
    ) else {
        panic!("expected vector")
    };
    assert_eq!(1, vector.len());
    assert!(vector[0].h.is_none());
    assert_eq!(count_from_histogram, vector[0].f);
}

struct Fanout {
    legs: Vec<std::sync::Arc<dyn Queryable>>,
}

struct FanoutQuerier {
    legs: Vec<Box<dyn mimir_promql::engine::Querier>>,
}

impl Queryable for Fanout {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_promql::engine::Querier>, String> {
        let mut legs = Vec::new();
        for leg in &self.legs {
            legs.push(leg.querier(mint, maxt)?);
        }
        Ok(Box::new(FanoutQuerier { legs }))
    }
}

impl mimir_promql::engine::Querier for FanoutQuerier {
    fn select(
        &self,
        sort_series: bool,
        matchers: &[mimir_promql::labels::LabelMatcher],
    ) -> Box<dyn mimir_promql::engine::storage::SeriesSet> {
        let sets = self
            .legs
            .iter()
            .map(|leg| leg.select(sort_series, matchers))
            .collect();
        Box::new(mimir_promql::engine::storage::ChainedSeriesSet::new(sets))
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestEngine_NativeHistogramsAsClassic
fn test_engine_native_histograms_as_classic() {
    let load = |name: &str| {
        let h = FloatHistogram {
            schema: -53,
            sum: 5.0,
            count: 4.0,
            custom_values: vec![1.0, 2.0],
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![1.0, 2.0, 1.0],
            ..Default::default()
        };
        let series = mimir_promql::engine::StorageSeries::from_points(
            Labels::from_strings(&["__name__", name]),
            &[],
            &[(0, h)],
        );
        let queryable: std::sync::Arc<dyn Queryable> =
            std::sync::Arc::new(StaticSeries::new(vec![Box::new(series)]));
        queryable
    };
    let fanout: std::sync::Arc<dyn Queryable> = std::sync::Arc::new(Fanout {
        legs: vec![load("local_seconds"), load("remote_seconds")],
    });
    let query = "local_seconds_count or on(__name__) remote_seconds_count";

    for enabled in [false, true] {
        let engine = Engine::new(EngineOpts {
            enable_native_histograms_as_classic: enabled,
            ..EngineOpts::default()
        });
        let value = engine_unit_support::instant(&engine, fanout.clone(), query, 0);
        let Value::Vector(vector) = value else {
            panic!("enabled={enabled}: expected vector")
        };
        let got: std::collections::BTreeMap<String, f64> = vector
            .into_iter()
            .map(|sample| (sample.metric.get("__name__").to_string(), sample.f))
            .collect();
        if !enabled {
            assert!(got.is_empty(), "enabled={enabled}: {got:?}");
            continue;
        }
        assert_eq!(
            std::collections::BTreeMap::from([
                ("local_seconds_count".to_string(), 4.0),
                ("remote_seconds_count".to_string(), 4.0),
            ]),
            got,
            "EngineOpts is missing enable_native_histograms_as_classic"
        );
    }

    let q = fanout.querier(i64::MIN, i64::MAX).unwrap();
    let mut set = q.select(
        false,
        &[mimir_promql::labels::LabelMatcher::new(
            mimir_promql::labels::MatchType::Equal,
            "__name__",
            "local_seconds_count",
        )
        .unwrap()],
    );
    assert!(!set.next());
    assert!(set.err().is_none());
}
