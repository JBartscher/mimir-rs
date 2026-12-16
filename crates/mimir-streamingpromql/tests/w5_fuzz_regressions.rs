//! Regression tests for divergences found by the Go-oracle fuzz suite
//! (crates/mimir-conformance/tests/w5_fuzz_promql_frontend.rs). Expected values come from the
//! upstream Go MQE; the tests themselves are pure Rust.

use std::sync::Arc;

use mimir_streamingpromql::engine::{Engine, EngineOptions, QueryLimits};
use mimir_streamingpromql::operators::selectors::{
    MemorySeries, MemoryStorage, StorageSample, StorageSeries,
};
use mimir_streamingpromql::result::Value;
use mimir_streamingpromql::types::data::{FPoint, HPoint};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::{Labels, LabelsBuilder};

fn labels(name: &str, extra: &[(&str, &str)]) -> Labels {
    let mut b = LabelsBuilder::new(Labels::empty());
    b.set("__name__", name);
    for (k, v) in extra {
        b.set(k, v);
    }
    b.labels()
}

fn hist(count: f64, hint: CounterResetHint, buckets: Vec<f64>) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: hint,
        schema: 0,
        zero_threshold: 0.001,
        count,
        sum: count,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: buckets.len() as u32,
        }],
        positive_buckets: buckets,
        ..FloatHistogram::default()
    }
}

fn hist_series(
    name: &str,
    extra: &[(&str, &str)],
    pts: Vec<(i64, FloatHistogram)>,
) -> Arc<dyn StorageSeries> {
    // Struct literal on purpose: MemorySeries::new rewrites hints like a TSDB chunk would.
    Arc::new(MemorySeries {
        labels: labels(name, extra),
        samples: pts
            .into_iter()
            .map(|(t, h)| {
                StorageSample::Histogram(HPoint {
                    t,
                    h: Some(Arc::new(h)),
                })
            })
            .collect(),
    })
}

fn float_series(name: &str, extra: &[(&str, &str)], pts: &[(i64, f64)]) -> Arc<dyn StorageSeries> {
    Arc::new(MemorySeries {
        labels: labels(name, extra),
        samples: pts
            .iter()
            .map(|&(t, f)| StorageSample::Float(FPoint { t, f }))
            .collect(),
    })
}

fn run(series: Vec<Arc<dyn StorageSeries>>, expr: &str, t: i64, delayed: bool) -> Value {
    let options = EngineOptions {
        enable_delayed_name_removal: delayed,
        ..EngineOptions::default()
    };
    let limits = QueryLimits {
        enable_delayed_name_removal: delayed,
        ..QueryLimits::default()
    };
    let engine = Engine::new(options, limits).unwrap();
    let mut q = engine
        .new_instant_query(Arc::new(MemoryStorage::new(series)), expr, t)
        .unwrap();
    let result = q.exec();
    q.close();
    assert!(result.error.is_none(), "{expr}: {:?}", result.error);
    result.value
}

#[test]
fn sum_and_avg_compact_the_resulting_histogram() {
    for expr in ["sum(h)", "avg(h)"] {
        let h = hist(
            4.0,
            CounterResetHint::UnknownCounterReset,
            vec![0.0, 4.0, 0.0],
        );
        match run(
            vec![hist_series("h", &[], vec![(60_000, h)])],
            expr,
            60_000,
            false,
        ) {
            Value::Vector(v) => {
                let h = v[0].h.as_ref().unwrap();
                assert_eq!(h.positive_buckets, vec![4.0], "{expr}");
                assert_eq!(
                    h.positive_spans,
                    vec![HistogramSpan {
                        offset: 1,
                        length: 1
                    }],
                    "{expr}"
                );
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn resets_compares_the_first_histogram_with_itself_like_upstream() {
    let reset = |c| hist(c, CounterResetHint::CounterReset, vec![1.0, 2.0]);
    let s = hist_series("h", &[], vec![(30_000, reset(3.0)), (60_000, reset(6.0))]);
    match run(vec![s], "resets(h[2m])", 60_000, false) {
        Value::Vector(v) => assert_eq!(v[0].f, 2.0),
        other => panic!("{other:?}"),
    }
}

#[test]
fn label_replace_to_the_metric_name_clears_the_delayed_drop_flag_even_without_a_match() {
    let s = float_series("c", &[("job", "a")], &[(0, 1.0), (60_000, 5.0)]);
    match run(
        vec![s],
        r#"label_replace(rate(c[2m]), "__name__", "", "nope", "x")"#,
        60_000,
        true,
    ) {
        Value::Vector(v) => assert_eq!(v[0].metric.get("__name__"), "c"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn clamp_functions_use_the_go_builtin_min_max() {
    let s = || vec![float_series("m", &[], &[(60_000, f64::NEG_INFINITY)])];
    // Builtin min(NaN, -Inf) propagates NaN (unlike math.Min used by the classic engine).
    match run(s(), "clamp_max(m, NaN)", 60_000, false) {
        Value::Vector(v) => assert!(v[0].f.is_nan()),
        other => panic!("{other:?}"),
    }
}

#[test]
fn topk_instant_follows_container_heap_tie_breaking() {
    let s = vec![
        float_series("c", &[("i", "1")], &[(60_000, 21.0)]),
        float_series("c", &[("i", "2")], &[(60_000, 18.0)]),
        float_series("c", &[("i", "3")], &[(60_000, 18.0)]),
        float_series("c", &[("i", "4")], &[(60_000, 30.0)]),
    ];
    match run(s, "topk(3, c)", 60_000, false) {
        Value::Vector(v) => {
            let mut by_value: Vec<(f64, String)> = v
                .iter()
                .map(|s| (s.f, s.metric.get("i").to_string()))
                .collect();
            by_value.sort_by(|a, b| b.0.total_cmp(&a.0));
            assert_eq!(
                by_value,
                vec![(30.0, "4".into()), (21.0, "1".into()), (18.0, "3".into())]
            );
        }
        other => panic!("{other:?}"),
    }
}
