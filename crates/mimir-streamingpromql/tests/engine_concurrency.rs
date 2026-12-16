#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/engine_concurrency_test.go.

use std::sync::Arc;
use std::thread;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

struct Case {
    expr: &'static str,
    start: i64,
    end: i64,
    step: i64,
}

// Upstream: pkg/streamingpromql/engine_concurrency_test.go::TestConcurrentQueries
#[test]
fn test_concurrent_queries() {
    let data = r#"
load 1m
  native_histogram{group="a", instance="1"} {{schema:3 sum:4 count:4 buckets:[1 2 1]}}+{{schema:3 sum:2 count:6 buckets:[1 2 3]}}x9
  native_histogram{group="a", instance="2"} {{schema:5 sum:8 count:7 buckets:[1 5 1]}}+{{schema:5 sum:10 count:7 buckets:[1 2 3 1]}}x9
  native_histogram{group="b", instance="1"} {{schema:5 sum:10 count:7 buckets:[1 2 3 1]}}+{{schema:5 sum:8 count:7 buckets:[1 5 1]}}x9
  native_histogram{group="b", instance="2"} {{schema:3 sum:4 count:4 buckets:[4]}}
  float{group="a", instance="1"} 1+2x9
  float{group="a", instance="2"} 3+2.5x9
  float{group="b", instance="1"} 1 2 4 2 7 1 2 3 4
  float{group="b", instance="2"} 1 9 2 8 11 12 13 14 15
"#;
    let storage = storage_from(data);
    let engine = Arc::new(Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap());
    let cases = vec![
        Case {
            expr: "rate(native_histogram[5m])",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "sum(native_histogram)",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "sum by (group) (native_histogram)",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "sum(rate(native_histogram[5m]))",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "count_over_time(native_histogram[5m])",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "sum_over_time(native_histogram[5m])",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "avg_over_time(native_histogram[5m])",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "rate(float[5m])",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "sum(float)",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "sum by (group) (float)",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "sum(rate(float[5m]))",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "count_over_time(float[5m])",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "sum_over_time(float[5m])",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "avg_over_time(float[5m])",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "float{group=\"a\"} and on (instance) float{group=\"b\"}",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "native_histogram{group=\"a\"} and on (instance) float{group=\"b\"}",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "native_histogram{group=\"a\"} and on (instance) native_histogram{group=\"b\"}",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "{group=\"a\"} and on (instance) float{group=\"b\"}",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "float{group=\"a\"} or on (instance) float{group=\"b\"}",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "native_histogram{group=\"a\"} or on (instance) float{group=\"b\"}",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "native_histogram{group=\"a\"} or on (instance) native_histogram{group=\"b\"}",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
        Case {
            expr: "{group=\"a\"} or on (instance) float{group=\"b\"}",
            start: 0,
            end: 10 * MINUTE,
            step: MINUTE,
        },
    ];
    let expected: Vec<String> = cases
        .iter()
        .map(|case| {
            let mut query = engine
                .new_range_query(storage.clone(), case.expr, case.start, case.end, case.step)
                .unwrap();
            let result = query.exec();
            query.close();
            require_success(&result);
            format!("{:?}", result.value)
        })
        .collect();

    let workers = cases.len() * 3;
    let queries_per_worker = 20;
    let cases = Arc::new(cases);
    let expected = Arc::new(expected);
    let mut handles = Vec::new();
    for worker in 0..workers {
        let engine = Arc::clone(&engine);
        let storage = storage.clone();
        let cases = Arc::clone(&cases);
        let expected = Arc::clone(&expected);
        handles.push(thread::spawn(move || {
            for iteration in 0..queries_per_worker {
                let idx = (worker * 7 + iteration * 11) % cases.len();
                let case = &cases[idx];
                let mut query = engine
                    .new_range_query(storage.clone(), case.expr, case.start, case.end, case.step)
                    .unwrap();
                let result = query.exec();
                query.close();
                require_success(&result);
                assert_eq!(
                    format!("{:?}", result.value),
                    expected[idx],
                    "{}",
                    case.expr
                );
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
}
