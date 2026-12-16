#![allow(clippy::unwrap_used)]
//! Lifecycle tests from upstream engine_test.go.

mod engine_unit_support;

use std::sync::Arc;
use std::time::Duration;

use engine_unit_support::*;
use mimir_promql::engine::storage::SeriesSet;
use mimir_promql::engine::{
    ActiveQueryTracker, Engine, EngineError, EngineOpts, Querier, Queryable,
};
use mimir_promql::labels::LabelMatcher;

struct ErrorQueryable(String);

struct ErrorSet(String);

impl SeriesSet for ErrorSet {
    fn next(&mut self) -> bool {
        false
    }
    fn at(&self) -> &dyn mimir_promql::engine::StorageSeriesTrait {
        panic!("empty error series set")
    }
    fn err(&self) -> Option<String> {
        Some(self.0.clone())
    }
}

struct ErrorQuerier(String);

impl Querier for ErrorQuerier {
    fn select(&self, _: bool, _: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        Box::new(ErrorSet(self.0.clone()))
    }
}

impl Queryable for ErrorQueryable {
    fn querier(&self, _: i64, _: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(ErrorQuerier(self.0.clone())))
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryTimeout
fn test_query_timeout() {
    let eng = Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_millis(5),
        ..EngineOpts::default()
    });
    let q = eng.new_test_query(Arc::new(|ctx| {
        std::thread::sleep(Duration::from_millis(100));
        match ctx.error() {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }));
    assert_eq!(Some(EngineError::QueryTimeout), q.exec().error());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryCancel
fn test_query_cancel() {
    let eng = Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_secs(10),
        ..EngineOpts::default()
    });
    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));
    let q = eng.new_test_query(Arc::new({
        let entered = entered.clone();
        let release = release.clone();
        move |ctx| {
            let _ = entered.wait();
            let _ = release.wait();
            match ctx.error() {
                Some(err) => Err(err),
                None => Ok(()),
            }
        }
    }));
    let res = std::thread::scope(|scope| {
        let handle = scope.spawn(|| q.exec());
        entered.wait();
        q.cancel();
        release.wait();
        handle.join().unwrap()
    });
    assert_eq!(Some(EngineError::QueryCanceled), res.error());

    let q = eng.new_test_query(Arc::new(|ctx| match ctx.error() {
        Some(err) => Err(err),
        None => Ok(()),
    }));
    q.cancel();
    assert!(q.exec().error().is_none());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryError
fn test_query_error() {
    let eng = Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_secs(10),
        ..EngineOpts::default()
    });
    let storage: Arc<dyn Queryable> = Arc::new(ErrorQueryable("storage error".to_string()));
    for query in ["foo", "foo[1m]"] {
        let q = eng
            .new_instant_query(storage.clone(), None, query, 1000)
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        assert!(q
            .exec()
            .error()
            .unwrap()
            .to_string()
            .contains("storage error"));
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestEngineShutdown
fn test_engine_shutdown() {
    let tracker = Arc::new(ActiveQueryTracker::new(10));
    let eng = Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_secs(10),
        active_query_tracker: Some(tracker),
        ..EngineOpts::default()
    });
    assert!(eng.close().is_ok());
    assert!(eng
        .new_instant_query(
            Arc::new(mimir_promql::engine::StaticSeries::new(vec![])),
            None,
            "1",
            0
        )
        .is_err());
    let q = eng.new_test_query(Arc::new(|ctx| match ctx.error() {
        Some(err) => Err(err),
        None => Ok(()),
    }));
    assert_eq!(Some(EngineError::QueryCanceled), q.exec().error());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestMaxQuerySamples
fn test_max_query_samples() {
    let (_, queryable) = loaded(
        "load 10s
  metric 1+1x100
  bigmetric{a=\"1\"} 1+1x100
  bigmetric{a=\"2\"} 1+1x100
  metricWith1HistogramEvery10Seconds {{schema:1 count:5 sum:20 buckets:[1 2 1 1]}}+{{schema:1 count:10 sum:5 buckets:[1 2 3 4]}}x100
",
    );
    let cases: &[(&str, usize, i64, i64, i64)] = &[
        ("1", 1, 1000, 0, 0),
        ("metric", 1, 1000, 0, 0),
        ("metric[20s]", 2, 10_000, 0, 0),
        ("rate(metric[20s])", 3, 10_000, 0, 0),
        ("metric[20s:5s]", 3, 10_000, 0, 0),
        ("metric[20s] @ 10", 2, 0, 0, 0),
        ("1", 3, 0, 2000, 1000),
        ("metric", 3, 0, 2000, 1000),
        ("metric", 3, 0, 10_000, 5000),
        ("rate(bigmetric[1s])", 1, 0, 10_000, 5000),
        ("metric @ 10", 3, 0, 10_000, 5000),
        ("rate(bigmetric[10s:1s] @ 10)", 32, 0, 10_000, 5000),
        (
            "rate(bigmetric[10s:1s] @ 10) + rate(bigmetric[10s:1s] @ 30)",
            34,
            0,
            10_000,
            5000,
        ),
        (
            "rate(bigmetric[10s:1s]) + rate(bigmetric[10s:1s] @ 30)",
            56,
            10_000,
            20_000,
            5000,
        ),
        (
            "rate(rate(bigmetric[10:1s] @ 10)[100s:25s] @ 1000)[100s:20s] @ 2000",
            32,
            10_000,
            0,
            0,
        ),
        (
            "rate(rate(bigmetric[10s:1s] @ 10)[100s:25s] @ 1000)[17s:1s] @ 2000",
            34,
            10_000,
            0,
            0,
        ),
        (
            "max_over_time(metricWith1HistogramEvery10Seconds[61s])[20s:5s]",
            91,
            201_000,
            0,
            0,
        ),
    ];
    for &(query, max_samples, start, end, step) in cases {
        for limit in [max_samples, max_samples - 1] {
            let eng = Engine::new(EngineOpts {
                max_samples: limit,
                timeout: Duration::from_secs(100),
                ..EngineOpts::default()
            });
            let q = if step == 0 {
                eng.new_instant_query(queryable.clone(), None, query, start)
            } else {
                eng.new_range_query(queryable.clone(), None, query, start, end, step)
            }
            .unwrap_or_else(|e| panic!("{query}: {e}"));
            let res = q.exec();
            if limit == max_samples {
                assert!(
                    res.error().is_none(),
                    "{query} @ {limit}: {:?}",
                    res.error()
                );
                assert_eq!(
                    max_samples as i64,
                    q.stats().peak_samples,
                    "{query}: {:?}",
                    q.stats()
                );
            } else {
                assert_eq!(
                    Some(EngineError::TooManySamples),
                    res.error(),
                    "{query} @ {limit}"
                );
            }
        }
    }
}
