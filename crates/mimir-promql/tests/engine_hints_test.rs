#![allow(clippy::unwrap_used)]
//! Hints, @ modifier, info and subquery tests from upstream engine_test.go (part 1).

mod engine_unit_support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use engine_unit_support::*;
use mimir_promql::engine::storage::{SelectHints, SeriesSet};
use mimir_promql::engine::{
    Engine, EngineOpts, EvalSample, Querier, Queryable, StaticSeries, Value,
};
use mimir_promql::labels::LabelMatcher;

#[allow(dead_code)]
fn vector_at(value: Value) -> Vec<EvalSample> {
    as_vector(value)
}

#[allow(dead_code)]
fn value_at(engine: &Engine, queryable: Arc<dyn Queryable>, query: &str, ts: i64) -> Value {
    instant(engine, queryable, query, ts)
}

struct HintRecorder {
    inner: Arc<dyn Queryable>,
    hints: Arc<Mutex<Vec<SelectHints>>>,
}

struct HintQuerier {
    inner: Box<dyn Querier>,
    hints: Arc<Mutex<Vec<SelectHints>>>,
}

impl Queryable for HintRecorder {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(HintQuerier {
            inner: self.inner.querier(mint, maxt)?,
            hints: self.hints.clone(),
        }))
    }
}

impl Querier for HintQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        self.inner.select(sort_series, matchers)
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.hints.lock().unwrap().push(hints.clone());
        self.inner.select_with_hints(sort_series, hints, matchers)
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestSelectHintsSetCorrectly
fn test_select_hints_set_correctly() {
    let hints = Arc::new(Mutex::new(Vec::new()));
    let inner: Arc<dyn Queryable> = Arc::new(StaticSeries::new(Vec::new()));
    let queryable: Arc<dyn Queryable> = Arc::new(HintRecorder {
        inner,
        hints: hints.clone(),
    });
    let eng = Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_secs(10),
        lookback_delta: Duration::from_secs(5),
        enable_at_modifier: true,
        ..EngineOpts::default()
    });
    let cases: &[(&str, i64, i64, &[SelectHints])] = &[
        (
            "foo",
            10_000,
            0,
            &[SelectHints {
                start: 5001,
                end: 10_000,
                ..Default::default()
            }],
        ),
        (
            "foo @ 15",
            10_000,
            0,
            &[SelectHints {
                start: 10_001,
                end: 15_000,
                ..Default::default()
            }],
        ),
        (
            "foo @ 1",
            10_000,
            0,
            &[SelectHints {
                start: -3999,
                end: 1000,
                ..Default::default()
            }],
        ),
        (
            "foo[2m]",
            200_000,
            0,
            &[SelectHints {
                start: 80_001,
                end: 200_000,
                range: 120_000,
                ..Default::default()
            }],
        ),
        (
            "foo[2m] @ 180",
            200_000,
            0,
            &[SelectHints {
                start: 60_001,
                end: 180_000,
                range: 120_000,
                ..Default::default()
            }],
        ),
        (
            "foo[2m] @ 300",
            200_000,
            0,
            &[SelectHints {
                start: 180_001,
                end: 300_000,
                range: 120_000,
                ..Default::default()
            }],
        ),
        (
            "foo[2m] @ 60",
            200_000,
            0,
            &[SelectHints {
                start: -59_999,
                end: 60_000,
                range: 120_000,
                ..Default::default()
            }],
        ),
        (
            "foo[2m] offset 2m",
            300_000,
            0,
            &[SelectHints {
                start: 60_001,
                end: 180_000,
                range: 120_000,
                ..Default::default()
            }],
        ),
        (
            "foo[2m] @ 200 offset 2m",
            300_000,
            0,
            &[SelectHints {
                start: -39_999,
                end: 80_000,
                range: 120_000,
                ..Default::default()
            }],
        ),
        (
            "foo[2m:1s]",
            300_000,
            0,
            &[SelectHints {
                start: 175_001,
                end: 300_000,
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s])",
            300_000,
            0,
            &[SelectHints {
                start: 175_001,
                end: 300_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s] @ 300)",
            200_000,
            0,
            &[SelectHints {
                start: 175_001,
                end: 300_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s] @ 200)",
            200_000,
            0,
            &[SelectHints {
                start: 75_001,
                end: 200_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s] @ 100)",
            200_000,
            0,
            &[SelectHints {
                start: -24_999,
                end: 100_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s] offset 10s)",
            300_000,
            0,
            &[SelectHints {
                start: 165_001,
                end: 290_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time((foo offset 10s)[2m:1s] offset 10s)",
            300_000,
            0,
            &[SelectHints {
                start: 155_001,
                end: 280_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time((foo @ 200 offset 10s)[2m:1s] offset 10s)",
            300_000,
            0,
            &[SelectHints {
                start: 185_001,
                end: 190_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time((foo @ 200 offset 10s)[2m:1s] @ 100 offset 10s)",
            300_000,
            0,
            &[SelectHints {
                start: 185_001,
                end: 190_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time((foo offset 10s)[2m:1s] @ 100 offset 10s)",
            300_000,
            0,
            &[SelectHints {
                start: -44_999,
                end: 80_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "foo",
            10_000,
            20_000,
            &[SelectHints {
                start: 5001,
                end: 20_000,
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "foo @ 15",
            10_000,
            20_000,
            &[SelectHints {
                start: 10_001,
                end: 15_000,
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "foo @ 1",
            10_000,
            20_000,
            &[SelectHints {
                start: -3999,
                end: 1000,
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "rate(foo[2m] @ 180)",
            200_000,
            500_000,
            &[SelectHints {
                start: 60_001,
                end: 180_000,
                range: 120_000,
                func: "rate".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "rate(foo[2m] @ 300)",
            200_000,
            500_000,
            &[SelectHints {
                start: 180_001,
                end: 300_000,
                range: 120_000,
                func: "rate".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "rate(foo[2m] @ 60)",
            200_000,
            500_000,
            &[SelectHints {
                start: -59_999,
                end: 60_000,
                range: 120_000,
                func: "rate".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "rate(foo[2m])",
            200_000,
            500_000,
            &[SelectHints {
                start: 80_001,
                end: 500_000,
                range: 120_000,
                func: "rate".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "rate(foo[2m] offset 2m)",
            300_000,
            500_000,
            &[SelectHints {
                start: 60_001,
                end: 380_000,
                range: 120_000,
                func: "rate".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "rate(foo[2m:1s])",
            300_000,
            500_000,
            &[SelectHints {
                start: 175_001,
                end: 500_000,
                func: "rate".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s])",
            300_000,
            500_000,
            &[SelectHints {
                start: 175_001,
                end: 500_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s] offset 10s)",
            300_000,
            500_000,
            &[SelectHints {
                start: 165_001,
                end: 490_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s] @ 300)",
            200_000,
            500_000,
            &[SelectHints {
                start: 175_001,
                end: 300_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s] @ 200)",
            200_000,
            500_000,
            &[SelectHints {
                start: 75_001,
                end: 200_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time(foo[2m:1s] @ 100)",
            200_000,
            500_000,
            &[SelectHints {
                start: -24_999,
                end: 100_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time((foo offset 10s)[2m:1s] offset 10s)",
            300_000,
            500_000,
            &[SelectHints {
                start: 155_001,
                end: 480_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time((foo @ 200 offset 10s)[2m:1s] offset 10s)",
            300_000,
            500_000,
            &[SelectHints {
                start: 185_001,
                end: 190_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time((foo @ 200 offset 10s)[2m:1s] @ 100 offset 10s)",
            300_000,
            500_000,
            &[SelectHints {
                start: 185_001,
                end: 190_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "count_over_time((foo offset 10s)[2m:1s] @ 100 offset 10s)",
            300_000,
            500_000,
            &[SelectHints {
                start: -44_999,
                end: 80_000,
                func: "count_over_time".to_string(),
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "sum by (dim1) (foo)",
            10_000,
            0,
            &[SelectHints {
                start: 5001,
                end: 10_000,
                func: "sum".to_string(),
                grouping: vec!["dim1".to_string()],
                by: true,
                ..Default::default()
            }],
        ),
        (
            "sum without (dim1) (foo)",
            10_000,
            0,
            &[SelectHints {
                start: 5001,
                end: 10_000,
                func: "sum".to_string(),
                grouping: vec!["dim1".to_string()],
                by: false,
                ..Default::default()
            }],
        ),
        (
            "sum by (dim1) (avg_over_time(foo[1s]))",
            10_000,
            0,
            &[SelectHints {
                start: 9001,
                end: 10_000,
                func: "avg_over_time".to_string(),
                range: 1000,
                ..Default::default()
            }],
        ),
        (
            "sum by (dim1) (max by (dim2) (foo))",
            10_000,
            0,
            &[SelectHints {
                start: 5001,
                end: 10_000,
                func: "max".to_string(),
                grouping: vec!["dim2".to_string()],
                by: true,
                ..Default::default()
            }],
        ),
        (
            "(max by (dim1) (foo))[5s:1s]",
            10_000,
            0,
            &[SelectHints {
                start: 1,
                end: 10_000,
                func: "max".to_string(),
                grouping: vec!["dim1".to_string()],
                by: true,
                step: 1000,
                ..Default::default()
            }],
        ),
        (
            "(sum(http_requests{group=~\"p.*\"})+max(http_requests{group=~\"c.*\"}))[20s:5s]",
            120_000,
            0,
            &[
                SelectHints {
                    start: 95_001,
                    end: 120_000,
                    func: "sum".to_string(),
                    by: true,
                    step: 5000,
                    ..Default::default()
                },
                SelectHints {
                    start: 95_001,
                    end: 120_000,
                    func: "max".to_string(),
                    by: true,
                    step: 5000,
                    ..Default::default()
                },
            ],
        ),
        (
            "foo @ 50 + bar @ 250 + baz @ 900",
            100_000,
            500_000,
            &[
                SelectHints {
                    start: 45_001,
                    end: 50_000,
                    step: 1000,
                    ..Default::default()
                },
                SelectHints {
                    start: 245_001,
                    end: 250_000,
                    step: 1000,
                    ..Default::default()
                },
                SelectHints {
                    start: 895_001,
                    end: 900_000,
                    step: 1000,
                    ..Default::default()
                },
            ],
        ),
        (
            "foo @ 50 + bar + baz @ 900",
            100_000,
            500_000,
            &[
                SelectHints {
                    start: 45_001,
                    end: 50_000,
                    step: 1000,
                    ..Default::default()
                },
                SelectHints {
                    start: 95_001,
                    end: 500_000,
                    step: 1000,
                    ..Default::default()
                },
                SelectHints {
                    start: 895_001,
                    end: 900_000,
                    step: 1000,
                    ..Default::default()
                },
            ],
        ),
        (
            "rate(foo[2s] @ 50) + bar @ 250 + baz @ 900",
            100_000,
            500_000,
            &[
                SelectHints {
                    start: 48_001,
                    end: 50_000,
                    step: 1000,
                    func: "rate".to_string(),
                    range: 2000,
                    ..Default::default()
                },
                SelectHints {
                    start: 245_001,
                    end: 250_000,
                    step: 1000,
                    ..Default::default()
                },
                SelectHints {
                    start: 895_001,
                    end: 900_000,
                    step: 1000,
                    ..Default::default()
                },
            ],
        ),
        (
            "rate(foo[2s:1s] @ 50) + bar + baz",
            100_000,
            500_000,
            &[
                SelectHints {
                    start: 43_001,
                    end: 50_000,
                    step: 1000,
                    func: "rate".to_string(),
                    ..Default::default()
                },
                SelectHints {
                    start: 95_001,
                    end: 500_000,
                    step: 1000,
                    ..Default::default()
                },
                SelectHints {
                    start: 95_001,
                    end: 500_000,
                    step: 1000,
                    ..Default::default()
                },
            ],
        ),
        (
            "rate(foo[2s:1s] @ 50) + bar + rate(baz[2m:1s] @ 900 offset 2m)",
            100_000,
            500_000,
            &[
                SelectHints {
                    start: 43_001,
                    end: 50_000,
                    step: 1000,
                    func: "rate".to_string(),
                    ..Default::default()
                },
                SelectHints {
                    start: 95_001,
                    end: 500_000,
                    step: 1000,
                    ..Default::default()
                },
                SelectHints {
                    start: 655_001,
                    end: 780_000,
                    step: 1000,
                    func: "rate".to_string(),
                    ..Default::default()
                },
            ],
        ),
        (
            "sum_over_time(sum_over_time(metric{job=\"1\"}[100s])[100s:25s] @ 50)[3s:1s] @ 3000",
            100_000,
            0,
            &[SelectHints {
                start: -149_999,
                end: 50_000,
                range: 100_000,
                func: "sum_over_time".to_string(),
                step: 25_000,
                ..Default::default()
            }],
        ),
        (
            "sum_over_time(sum_over_time(metric{job=\"1\"}[100s])[100s:25s] @ 3000)[3s:1s] @ 50",
            100_000,
            0,
            &[SelectHints {
                start: 2_800_001,
                end: 3_000_000,
                range: 100_000,
                func: "sum_over_time".to_string(),
                step: 25_000,
                ..Default::default()
            }],
        ),
    ];
    for &(query, start, end, expected) in cases {
        hints.lock().unwrap().clear();
        let q = if end == 0 {
            eng.new_instant_query(queryable.clone(), None, query, start)
        } else {
            eng.new_range_query(queryable.clone(), None, query, start, end, 1000)
        }
        .unwrap_or_else(|e| panic!("{query}: {e}"));
        assert!(q.exec().error().is_none(), "{query}");
        assert_eq!(
            expected.to_vec(),
            *hints.lock().unwrap(),
            "{query} @ {start}..{end}"
        );
    }
}
