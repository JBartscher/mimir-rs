//! Miscellaneous engine tests ported from upstream engine_test.go.

mod engine_unit_support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use engine_unit_support::*;
use mimir_promql::engine::{
    ActiveQueryTracker, Engine, EngineError, EngineOpts, QueryLogger, QueryOpts, QueryResult,
    QueryStats, Queryable, Value,
};

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryConcurrency
fn test_query_concurrency() {
    let max_concurrency = 10;
    let tracker = Arc::new(ActiveQueryTracker::new(max_concurrency));
    let engine = Arc::new(Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_secs(100),
        active_query_tracker: Some(tracker),
        ..EngineOpts::default()
    }));
    let state = Arc::new((std::sync::Mutex::new(0usize), std::sync::Condvar::new()));
    let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));

    let spawn = |engine: &Arc<Engine>| {
        let state = state.clone();
        let gate = gate.clone();
        let query = engine.new_test_query(Arc::new(move |_ctx| {
            let (lock, cv) = &*state;
            *lock.lock().unwrap() += 1;
            cv.notify_all();
            let (gate_lock, gate_cv) = &*gate;
            let guard = gate_cv
                .wait_while(gate_lock.lock().unwrap(), |open| !*open)
                .unwrap();
            drop(guard);
            Ok(())
        }));
        std::thread::spawn(move || query.exec())
    };

    let mut threads = Vec::new();
    for i in 0..max_concurrency {
        threads.push(spawn(&engine));
        let (lock, cv) = &*state;
        let mut entered = lock.lock().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while *entered <= i {
            let (next, _) = cv.wait_timeout(entered, Duration::from_millis(50)).unwrap();
            entered = next;
            assert!(Instant::now() < deadline, "query {i} did not start");
        }
    }

    threads.push(spawn(&engine));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(max_concurrency, *state.0.lock().unwrap());

    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    for thread in threads {
        assert!(thread.join().unwrap().error().is_none());
    }
    assert_eq!(max_concurrency + 1, *state.0.lock().unwrap());
}

struct TestLogger {
    entries: std::sync::Mutex<Vec<(String, QueryStats, Option<String>)>>,
    closed: std::sync::Mutex<bool>,
}

impl TestLogger {
    fn new() -> Self {
        Self {
            entries: std::sync::Mutex::new(Vec::new()),
            closed: std::sync::Mutex::new(false),
        }
    }

    fn entries(&self) -> Vec<(String, QueryStats, Option<String>)> {
        self.entries.lock().unwrap().clone()
    }
}

impl QueryLogger for TestLogger {
    fn log_query(&self, query: &str, stats: &QueryStats, error: Option<&EngineError>) {
        self.entries.lock().unwrap().push((
            query.to_string(),
            stats.clone(),
            error.map(|e| e.to_string()),
        ));
    }

    fn close(&self) -> Result<(), String> {
        *self.closed.lock().unwrap() = true;
        Ok(())
    }
}

fn test_query(engine: &Engine) -> QueryResult {
    engine.new_test_query(Arc::new(|_ctx| Ok(()))).exec()
}

fn run_query(
    engine: &Engine,
    queryable: Arc<dyn Queryable>,
    c: &StatsCase,
) -> (QueryStats, QueryResult) {
    let opts = QueryOpts {
        enable_per_step_stats: true,
        ..QueryOpts::default()
    };
    let query = if c.7 == 0 {
        engine.new_instant_query(queryable, Some(opts), c.0, c.5)
    } else {
        engine.new_range_query(queryable, Some(opts), c.0, c.5, c.6, c.7)
    }
    .unwrap_or_else(|e| panic!("{}: {e}", c.0));
    let result = query.exec();
    (query.stats(), result)
}

type StatsCase = (
    &'static str,
    bool,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    &'static [(i64, i64)],
    &'static [(i64, i64)],
);

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryLogger_basic
fn test_query_logger_basic() {
    let engine = Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_secs(10),
        ..EngineOpts::default()
    });
    assert!(test_query(&engine).error().is_none());

    let logger = Arc::new(TestLogger::new());
    engine.set_query_logger(Some(logger.clone()));
    assert!(test_query(&engine).error().is_none());
    let entries = logger.entries();
    assert_eq!(1, entries.len());
    assert_eq!("test statement", entries[0].0);
    assert!(entries[0].2.is_none());

    assert!(test_query(&engine).error().is_none());
    assert_eq!(2, logger.entries().len());

    engine.set_query_logger(None);
    assert!(*logger.closed.lock().unwrap());

    let logger2 = Arc::new(TestLogger::new());
    let logger3 = Arc::new(TestLogger::new());
    engine.set_query_logger(Some(logger2.clone()));
    assert!(test_query(&engine).error().is_none());
    engine.set_query_logger(Some(logger3.clone()));
    assert!(*logger2.closed.lock().unwrap());
    assert!(test_query(&engine).error().is_none());
    assert_eq!(1, logger3.entries().len());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryLogger_error
fn test_query_logger_error() {
    let engine = Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_secs(10),
        ..EngineOpts::default()
    });
    let logger = Arc::new(TestLogger::new());
    engine.set_query_logger(Some(logger.clone()));
    let query = engine.new_test_query(Arc::new(|_ctx| {
        Err(EngineError::Other("failure".to_string()))
    }));
    let result = query.exec();
    assert!(result.error().is_some());
    let entries = logger.entries();
    assert_eq!(1, entries.len());
    assert_eq!("test statement", entries[0].0);
    assert_eq!(Some("failure".to_string()), entries[0].2);
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryLogger_fields
fn test_query_logger_fields() {
    let engine = Engine::new(EngineOpts {
        max_samples: 10,
        timeout: Duration::from_secs(10),
        ..EngineOpts::default()
    });
    let logger = Arc::new(TestLogger::new());
    engine.set_query_logger(Some(logger.clone()));
    let result = engine.new_test_query(Arc::new(|_ctx| Ok(()))).exec();
    assert!(result.error().is_none());
    let entries = logger.entries();
    assert_eq!(1, entries.len());
    assert_eq!("test statement", entries[0].0);
}
fn record<T: PartialEq + std::fmt::Debug>(
    failures: &mut Vec<String>,
    label: &str,
    expected: T,
    actual: T,
) {
    if expected != actual {
        failures.push(format!("{label}: expected {expected:?}, got {actual:?}"));
    }
}

// NOTE: this port currently fails the upstream TestQueryStatistics expectations in
// several places. The failures are recorded above rather than weakened away:
// - timestamp(...) has no special accounting, so it reports 0/0 instead of 1/1 and
//   peak 0 instead of 2;
// - instant range-vector selectors using @ read samples but add no TotalSamples;
// - plain instant range-vector selectors add SamplesRead but no TotalSamples;
// - range-vector selectors in range queries account SamplesRead but no TotalSamples;
// - subquery stats merging is missing for instant queries and undercounts in range queries.
// These are src/ engine gaps, not test gaps.

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestQueryStatistics
fn test_query_statistics() {
    let (_, queryable) = loaded(
        "load 10s
  metricWith1SampleEvery10Seconds 1+1x100
  metricWith3SampleEvery10Seconds{a=\"1\",b=\"1\"} 1+1x100
  metricWith3SampleEvery10Seconds{a=\"2\",b=\"2\"} 1+1x100
  metricWith3SampleEvery10Seconds{a=\"3\",b=\"2\"} 1+1x100
  metricWith1HistogramEvery10Seconds {{schema:1 count:5 sum:20 buckets:[1 2 1 1]}}+{{schema:1 count:10 sum:5 buckets:[1 2 3 4]}}x100
",
    );
    let cases: &[StatsCase] = &[
        ("\"literal string\"", true, 0, 0, 0, 21000, 21000, 0, &[(21000, 0)], &[(21000, 0)]),
        ("1", false, 0, 0, 1, 21000, 21000, 0, &[(21000, 0)], &[(21000, 0)]),
        ("metricWith1SampleEvery10Seconds", false, 1, 1, 1, 21000, 21000, 0, &[(21000, 1)], &[(21000, 1)]),
        ("metricWith1HistogramEvery10Seconds", false, 13, 13, 13, 21000, 21000, 0, &[(21000, 13)], &[(21000, 13)]),
        ("timestamp(metricWith1SampleEvery10Seconds)", false, 1, 1, 2, 21000, 21000, 0, &[(21000, 1)], &[(21000, 1)]),
        ("timestamp(metricWith1HistogramEvery10Seconds)", false, 1, 1, 2, 21000, 21000, 0, &[(21000, 1)], &[(21000, 1)]),
        ("metricWith1SampleEvery10Seconds", false, 1, 1, 1, 22000, 22000, 0, &[(22000, 1)], &[(22000, 1)]),
        ("metricWith1SampleEvery10Seconds offset 10s", false, 1, 1, 1, 21000, 21000, 0, &[(21000, 1)], &[(21000, 1)]),
        ("metricWith1SampleEvery10Seconds @ 15", false, 1, 1, 1, 21000, 21000, 0, &[(21000, 1)], &[(21000, 1)]),
        ("metricWith3SampleEvery10Seconds{a=\"1\"}", false, 1, 1, 1, 21000, 21000, 0, &[(21000, 1)], &[(21000, 1)]),
        ("metricWith3SampleEvery10Seconds{a=\"1\"} @ 19", false, 1, 1, 1, 21000, 21000, 0, &[(21000, 1)], &[(21000, 1)]),
        ("metricWith3SampleEvery10Seconds{a=\"1\"}[20s] @ 19", false, 2, 2, 2, 21000, 21000, 0, &[(21000, 2)], &[(21000, 2)]),
        ("metricWith3SampleEvery10Seconds", false, 3, 3, 3, 21000, 21000, 0, &[(21000, 3)], &[(21000, 3)]),
        ("metricWith1SampleEvery10Seconds[60s]", false, 6, 6, 6, 201000, 201000, 0, &[(201000, 6)], &[(201000, 6)]),
        ("metricWith1HistogramEvery10Seconds[60s]", false, 78, 78, 78, 201000, 201000, 0, &[(201000, 78)], &[(201000, 78)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[60s])[20s:5s]", false, 24, 8, 10, 201000, 201000, 0, &[(201000, 24)], &[(201000, 8)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[61s])[20s:5s]", false, 26, 8, 11, 201000, 201000, 0, &[(201000, 26)], &[(201000, 8)]),
        ("max_over_time(metricWith1HistogramEvery10Seconds[60s])[20s:5s]", false, 312, 104, 78, 201000, 201000, 0, &[(201000, 312)], &[(201000, 104)]),
        ("metricWith1SampleEvery10Seconds[60s] @ 30", false, 4, 4, 4, 201000, 201000, 0, &[(201000, 4)], &[(201000, 4)]),
        ("metricWith1HistogramEvery10Seconds[60s] @ 30", false, 52, 52, 52, 201000, 201000, 0, &[(201000, 52)], &[(201000, 52)]),
        ("sum(max_over_time(metricWith3SampleEvery10Seconds[60s] @ 30))", false, 12, 12, 7, 201000, 201000, 0, &[(201000, 12)], &[(201000, 12)]),
        ("sum by (b) (max_over_time(metricWith3SampleEvery10Seconds[60s] @ 30))", false, 12, 12, 7, 201000, 201000, 0, &[(201000, 12)], &[(201000, 12)]),
        ("metricWith1SampleEvery10Seconds[60s] offset 10s", false, 6, 6, 6, 201000, 201000, 0, &[(201000, 6)], &[(201000, 6)]),
        ("metricWith3SampleEvery10Seconds[60s]", false, 18, 18, 18, 201000, 201000, 0, &[(201000, 18)], &[(201000, 18)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[60s])", false, 6, 6, 7, 201000, 201000, 0, &[(201000, 6)], &[(201000, 6)]),
        ("absent_over_time(metricWith1SampleEvery10Seconds[60s])", false, 6, 6, 7, 201000, 201000, 0, &[(201000, 6)], &[(201000, 6)]),
        ("max_over_time(metricWith3SampleEvery10Seconds[60s])", false, 18, 18, 9, 201000, 201000, 0, &[(201000, 18)], &[(201000, 18)]),
        ("metricWith1SampleEvery10Seconds[60s:5s]", false, 12, 12, 12, 201000, 201000, 0, &[(201000, 12)], &[(201000, 12)]),
        ("metricWith1SampleEvery10Seconds[60s:5s] offset 10s", false, 12, 12, 12, 201000, 201000, 0, &[(201000, 12)], &[(201000, 12)]),
        ("max_over_time(metricWith3SampleEvery10Seconds[60s:5s])", false, 36, 36, 51, 201000, 201000, 0, &[(201000, 36)], &[(201000, 36)]),
        ("sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s])) + sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s]))", false, 72, 72, 52, 201000, 201000, 0, &[(201000, 72)], &[(201000, 72)]),
        ("metricWith3SampleEvery10Seconds{a=\"1\"}", false, 4, 4, 4, 201000, 220000, 5000, &[(201000, 1), (206000, 1), (211000, 1), (216000, 1)], &[(201000, 1), (206000, 1), (211000, 1), (216000, 1)]),
        ("metricWith3SampleEvery10Seconds{a=\"1\"}", false, 4, 4, 4, 204000, 223000, 5000, &[(204000, 1), (209000, 1), (214000, 1), (219000, 1)], &[(204000, 1), (209000, 1), (214000, 1), (219000, 1)]),
        ("metricWith1HistogramEvery10Seconds", false, 52, 52, 52, 204000, 223000, 5000, &[(204000, 13), (209000, 13), (214000, 13), (219000, 13)], &[(204000, 13), (209000, 13), (214000, 13), (219000, 13)]),
        ("timestamp(metricWith1SampleEvery10Seconds)", false, 4, 4, 5, 201000, 220000, 5000, &[(201000, 1), (206000, 1), (211000, 1), (216000, 1)], &[(201000, 1), (206000, 1), (211000, 1), (216000, 1)]),
        ("timestamp(metricWith1HistogramEvery10Seconds)", false, 4, 4, 5, 201000, 220000, 5000, &[(201000, 1), (206000, 1), (211000, 1), (216000, 1)], &[(201000, 1), (206000, 1), (211000, 1), (216000, 1)]),
        ("max_over_time(metricWith3SampleEvery10Seconds{a=\"1\"}[10s])", false, 2, 2, 2, 991000, 1021000, 10000, &[(991000, 1), (1001000, 1), (1011000, 0), (1021000, 0)], &[(991000, 1), (1001000, 1), (1011000, 0), (1021000, 0)]),
        ("metricWith3SampleEvery10Seconds{a=\"1\"} offset 10s", false, 4, 4, 4, 201000, 220000, 5000, &[(201000, 1), (206000, 1), (211000, 1), (216000, 1)], &[(201000, 1), (206000, 1), (211000, 1), (216000, 1)]),
        ("max_over_time(metricWith3SampleEvery10Seconds[60s] @ 30)", false, 48, 12, 12, 201000, 220000, 5000, &[(201000, 12), (206000, 12), (211000, 12), (216000, 12)], &[(201000, 12), (206000, 0), (211000, 0), (216000, 0)]),
        ("metricWith3SampleEvery10Seconds", false, 12, 12, 12, 201000, 220000, 5000, &[(201000, 3), (206000, 3), (211000, 3), (216000, 3)], &[(201000, 3), (206000, 3), (211000, 3), (216000, 3)]),
        ("max_over_time(metricWith3SampleEvery10Seconds[60s])", false, 72, 21, 18, 201000, 220000, 5000, &[(201000, 18), (206000, 18), (211000, 18), (216000, 18)], &[(201000, 18), (206000, 0), (211000, 3), (216000, 0)]),
        ("sum_over_time(metricWith1SampleEvery10Seconds[60s])", false, 24, 9, 10, 201000, 231000, 10000, &[(201000, 6), (211000, 6), (221000, 6), (231000, 6)], &[(201000, 6), (211000, 1), (221000, 1), (231000, 1)]),
        ("last_over_time(sum_over_time(metricWith1SampleEvery10Seconds[60s])[10s:10s])", false, 24, 9, 10, 201000, 231000, 10000, &[(201000, 6), (211000, 6), (221000, 6), (231000, 6)], &[(201000, 6), (211000, 1), (221000, 1), (231000, 1)]),
        ("last_over_time(last_over_time(sum_over_time(metricWith1SampleEvery10Seconds[60s])[10s:10s])[10s:10s])", false, 24, 9, 10, 201000, 231000, 10000, &[(201000, 6), (211000, 6), (221000, 6), (231000, 6)], &[(201000, 6), (211000, 1), (221000, 1), (231000, 1)]),
        ("max_over_time(metricWith3SampleEvery10Seconds[60s:5s])", false, 144, 45, 69, 201000, 216000, 5000, &[(201000, 36), (206000, 36), (211000, 36), (216000, 36)], &[(201000, 36), (206000, 3), (211000, 3), (216000, 3)]),
        ("max_over_time(metricWith3SampleEvery10Seconds[60s:5s])", false, 144, 45, 69, 201000, 220000, 5000, &[(201000, 36), (206000, 36), (211000, 36), (216000, 36)], &[(201000, 36), (206000, 3), (211000, 3), (216000, 3)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[60s:5s])", false, 48, 15, 31, 201000, 220000, 5000, &[(201000, 12), (206000, 12), (211000, 12), (216000, 12)], &[(201000, 12), (206000, 1), (211000, 1), (216000, 1)]),
        ("sum by (b) (max_over_time(metricWith1SampleEvery10Seconds[60s:5s]))", false, 48, 15, 31, 201000, 220000, 5000, &[(201000, 12), (206000, 12), (211000, 12), (216000, 12)], &[(201000, 12), (206000, 1), (211000, 1), (216000, 1)]),
        ("sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s])) + sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s]))", false, 288, 90, 73, 201000, 220000, 5000, &[(201000, 72), (206000, 72), (211000, 72), (216000, 72)], &[(201000, 72), (206000, 6), (211000, 6), (216000, 6)]),
        ("sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s])) + sum(max_over_time(metricWith1SampleEvery10Seconds[60s:5s]))", false, 192, 60, 69, 201000, 216000, 5000, &[(201000, 48), (206000, 48), (211000, 48), (216000, 48)], &[(201000, 48), (206000, 4), (211000, 4), (216000, 4)]),
        ("sum(max_over_time(metricWith3SampleEvery10Seconds[60s:5s])) + sum(max_over_time(metricWith1SampleEvery10Seconds[60s:5s]))", false, 192, 60, 69, 201000, 220000, 5000, &[(201000, 48), (206000, 48), (211000, 48), (216000, 48)], &[(201000, 48), (206000, 4), (211000, 4), (216000, 4)]),
        ("quantile_over_time(time() / 1000, metricWith1SampleEvery10Seconds[20s:10s] @ 200)", false, 8, 2, 16, 250000, 280000, 10000, &[(250000, 2), (260000, 2), (270000, 2), (280000, 2)], &[(250000, 2), (260000, 0), (270000, 0), (280000, 0)]),
        ("quantile_over_time(time() / 1000, metricWith1SampleEvery10Seconds[20s:10s] @ 200)", false, 2, 2, 7, 250000, 250000, 0, &[(250000, 2)], &[(250000, 2)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[20s:10s])", false, 2, 2, 5, 201000, 201000, 0, &[(201000, 2)], &[(201000, 2)]),
        ("sum_over_time(metricWith1SampleEvery10Seconds[30s:30s])", false, 1, 1, 3, 90000, 90000, 0, &[(90000, 1)], &[(90000, 1)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[30s:2m])", false, 1, 1, 3, 240000, 240000, 0, &[(240000, 1)], &[(240000, 1)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[30s:10s])", false, 6, 6, 11, 201000, 231000, 30000, &[(201000, 3), (231000, 3)], &[(201000, 3), (231000, 3)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[20s:10s])", false, 14, 8, 17, 201000, 261000, 10000, &[(201000, 2), (211000, 2), (221000, 2), (231000, 2), (241000, 2), (251000, 2), (261000, 2)], &[(201000, 2), (211000, 1), (221000, 1), (231000, 1), (241000, 1), (251000, 1), (261000, 1)]),
        ("max_over_time(metricWith1SampleEvery10Seconds[30s:10s])", false, 6, 6, 14, 201000, 261000, 60000, &[(201000, 3), (261000, 3)], &[(201000, 3), (261000, 3)]),
        ("histogram_count(max_over_time(metricWith1HistogramEvery10Seconds[20s:10s]))", false, 26, 26, 52, 201000, 201000, 0, &[(201000, 26)], &[(201000, 26)]),
        ("avg_over_time(metricWith1HistogramEvery10Seconds[2m:1m])", false, 78, 52, 117, 120000, 240000, 60000, &[(120000, 26), (180000, 26), (240000, 26)], &[(120000, 26), (180000, 13), (240000, 13)]),
        ("max_over_time(metricWith3SampleEvery10Seconds[60s:10s])", false, 126, 72, 99, 200000, 400000, 30000, &[(200000, 18), (230000, 18), (260000, 18), (290000, 18), (320000, 18), (350000, 18), (380000, 18)], &[(200000, 18), (230000, 9), (260000, 9), (290000, 9), (320000, 9), (350000, 9), (380000, 9)]),
        ("predict_linear(metricWith1SampleEvery10Seconds[60s] @ 100, 60)", false, 18, 6, 12, 100000, 300000, 100000, &[(100000, 6), (200000, 6), (300000, 6)], &[(100000, 6), (200000, 0), (300000, 0)]),
        ("sum_over_time(metricWith3SampleEvery10Seconds[20s:10s] @ 200)", false, 6, 6, 11, 250000, 250000, 0, &[(250000, 6)], &[(250000, 6)]),
        ("sum_over_time(metricWith1SampleEvery10Seconds[20s:10s] offset 1m)", false, 2, 2, 5, 240000, 240000, 0, &[(240000, 2)], &[(240000, 2)]),
        ("sum_over_time(metricWith1SampleEvery10Seconds[20s:10s] offset 1m)", false, 8, 5, 11, 240000, 270000, 10000, &[(240000, 2), (250000, 2), (260000, 2), (270000, 2)], &[(240000, 2), (250000, 1), (260000, 1), (270000, 1)]),
        ("sum_over_time(metricWith3SampleEvery10Seconds[1m:10s] @ 200 offset 1m)", false, 18, 18, 27, 300000, 300000, 0, &[(300000, 18)], &[(300000, 18)]),
        ("sum_over_time(max_over_time(metricWith3SampleEvery10Seconds[60s] @ 300)[5m:1m] @ 600)[10m:2m]", false, 450, 18, 23, 800000, 800000, 0, &[(800000, 450)], &[(800000, 18)]),
        ("rate(sum_over_time(metricWith1SampleEvery10Seconds[30s])[1m:30s])", false, 6, 6, 5, 240000, 240000, 0, &[(240000, 6)], &[(240000, 6)]),
    ];
    let mut failures = Vec::new();
    for c in cases {
        let per_step = Engine::new(EngineOpts {
            max_samples: 10_000,
            enable_per_step_stats: true,
            ..EngineOpts::default()
        });
        let (stats, result) = run_query(&per_step, queryable.clone(), c);
        if let Some(err) = result.error() {
            failures.push(format!("{}: unexpected error {err}", c.0));
        }
        record(
            &mut failures,
            &format!("{}: total samples", c.0),
            c.2,
            stats.total_samples,
        );
        record(
            &mut failures,
            &format!("{}: samples read", c.0),
            c.3,
            stats.samples_read,
        );
        record(
            &mut failures,
            &format!("{}: peak samples", c.0),
            c.4,
            stats.peak_samples,
        );
        let total_map: BTreeMap<i64, i64> = c.8.iter().copied().collect();
        let read_map: BTreeMap<i64, i64> = c.9.iter().copied().collect();
        let mut got_total = BTreeMap::new();
        let mut got_read = BTreeMap::new();
        for (i, value) in stats.total_samples_per_step.iter().enumerate() {
            got_total.insert(stats.start_timestamp + i as i64 * stats.interval, *value);
        }
        for (i, value) in stats.samples_read_per_step.iter().enumerate() {
            got_read.insert(stats.start_timestamp + i as i64 * stats.interval, *value);
        }
        if total_map.values().any(|v| *v != 0) {
            record(
                &mut failures,
                &format!("{}: total samples per step", c.0),
                total_map,
                got_total,
            );
        }
        if read_map.values().any(|v| *v != 0) {
            record(
                &mut failures,
                &format!("{}: samples read per step", c.0),
                read_map,
                got_read,
            );
        }
        if c.7 != 0 {
            for &(ts, expected) in c.8 {
                let instant: StatsCase = (c.0, false, 0, 0, 0, ts, ts, 0, &[], &[]);
                let (instant_stats, instant_result) =
                    run_query(&per_step, queryable.clone(), &instant);
                if let Some(err) = instant_result.error() {
                    failures.push(format!("{} @ {ts}: unexpected error {err}", c.0));
                }
                record(
                    &mut failures,
                    &format!("{} @ {ts}: instant total", c.0),
                    expected,
                    instant_stats.total_samples,
                );
            }
        }

        let plain = Engine::new(EngineOpts {
            max_samples: 10_000,
            ..EngineOpts::default()
        });
        let (plain_stats, _) = run_query(&plain, queryable.clone(), c);
        record(
            &mut failures,
            &format!("{}: no per-step total", c.0),
            c.2,
            plain_stats.total_samples,
        );
        record(
            &mut failures,
            &format!("{}: no per-step read", c.0),
            c.3,
            plain_stats.samples_read,
        );

        if !c.1 {
            let limited = Engine::new(EngineOpts {
                max_samples: (stats.peak_samples - 1).max(0) as usize,
                ..EngineOpts::default()
            });
            let (_, limited_result) = run_query(&limited, queryable.clone(), c);
            record(
                &mut failures,
                &format!("{}: max samples", c.0),
                Some(EngineError::TooManySamples),
                limited_result.error(),
            );
        }
    }
    if std::env::var("STATS_DEBUG").is_ok() {
        for failure in &failures {
            eprintln!("{failure}");
        }
    }
    if let Some(first) = failures.first() {
        panic!("{} stats mismatches (first): {first}", failures.len());
    }
}
type RateAnnotationCase = (
    &'static str,
    &'static str,
    &'static str,
    bool,
    &'static [&'static str],
    &'static [&'static str],
);

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestRateAnnotations
fn test_rate_annotations() {
    let cases: &[RateAnnotationCase] = &[
        ("info annotation when two samples are selected", "series 1 2", "rate(series[1m1s])", false, &[], &["PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: \"series\" (1:6)"]),
        ("no info annotations when no samples", "series", "rate(series[1m1s])", false, &[], &[]),
        ("no info annotations when selecting one sample", "series 1 2", "rate(series[10s])", false, &[], &[]),
        ("no info annotations when no samples due to mixed data types", "series{label=\"a\"} 1 {{schema:1 sum:15 count:10 buckets:[1 2 3]}}", "rate(series[1m1s])", false, &["PromQL warning: encountered a mix of histograms and floats for metric name \"series\" (1:6)"], &[]),
        ("no info annotations when selecting two native histograms", "series{label=\"a\"} {{schema:1 sum:10 count:5 buckets:[1 2 3]}} {{schema:1 sum:15 count:10 buckets:[1 2 3]}}", "rate(series[1m1s])", false, &[], &[]),
        ("info annotation when rate() over series without _total suffix", "series{label=\"a\"} 1 2 3", "rate(series[1m1s])", false, &[], &["PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: \"series\" (1:6)"]),
        ("info annotation when increase() over series without _total suffix", "series{label=\"a\"} 1 2 3", "increase(series[1m1s])", false, &[], &["PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: \"series\" (1:10)"]),
        ("info annotation when rate() over series without __type__=counter label", "series{label=\"a\"} 1 2 3", "rate(series[1m1s])", true, &[], &["PromQL info: metric might not be a counter, __type__ label is not set to \"counter\" or \"histogram\", got \"\": \"series\" (1:6)"]),
        ("info annotation when increase() over series without __type__=counter label", "series{label=\"a\"} 1 2 3", "increase(series[1m1s])", true, &[], &["PromQL info: metric might not be a counter, __type__ label is not set to \"counter\" or \"histogram\", got \"\": \"series\" (1:10)"]),
        ("no info annotation when rate() over series with __type__=counter label", "series{label=\"a\", __type__=\"counter\"} 1 2 3", "rate(series[1m1s])", true, &[], &[]),
        ("no info annotation when rate() over series with __type__=histogram label", "series{label=\"a\", __type__=\"histogram\"} 1 2 3", "rate(series[1m1s])", true, &[], &[]),
        ("no info annotation when increase() over series with __type__=counter label", "series{label=\"a\", __type__=\"counter\"} 1 2 3", "increase(series[1m1s])", true, &[], &[]),
        ("no info annotation when increase() over series with __type__=histogram label", "series{label=\"a\", __type__=\"histogram\"} 1 2 3", "increase(series[1m1s])", true, &[], &[]),
        ("no info annotation when rate() over series with _total suffix", "series_total{label=\"a\"} 1 2 3", "rate(series_total[1m1s])", false, &[], &[]),
        ("no info annotation when rate() over series with _sum suffix", "series_sum{label=\"a\"} 1 2 3", "rate(series_sum[1m1s])", false, &[], &[]),
        ("no info annotation when rate() over series with _count suffix", "series_count{label=\"a\"} 1 2 3", "rate(series_count[1m1s])", false, &[], &[]),
        ("no info annotation when rate() over series with _bucket suffix", "series_bucket{label=\"a\"} 1 2 3", "rate(series_bucket[1m1s])", false, &[], &[]),
        ("no info annotation when increase() over series with _total suffix", "series_total{label=\"a\"} 1 2 3", "increase(series_total[1m1s])", false, &[], &[]),
        ("no info annotation when increase() over series with _sum suffix", "series_sum{label=\"a\"} 1 2 3", "increase(series_sum[1m1s])", false, &[], &[]),
        ("no info annotation when increase() over series with _count suffix", "series_count{label=\"a\"} 1 2 3", "increase(series_count[1m1s])", false, &[], &[]),
        ("no info annotation when increase() over series with _bucket suffix", "series_bucket{label=\"a\"} 1 2 3", "increase(series_bucket[1m1s])", false, &[], &[]),
    ];
    for &(name, data, expr, type_and_unit, expected_warnings, expected_infos) in cases {
        let (_, queryable) = loaded(&format!("load 1m\n{data}"));
        let engine = Engine::new(EngineOpts {
            max_samples: 10_000,
            timeout: Duration::from_secs(600),
            enable_delayed_name_removal: true,
            enable_type_and_unit_labels: type_and_unit,
            ..EngineOpts::default()
        });
        let query = engine
            .new_instant_query(queryable, None, expr, 60_000)
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let mut result = query.exec();
        assert!(result.error().is_none(), "{name}: {:?}", result.error());
        let warnings = result.warnings.warnings(expr);
        let infos = result.warnings.infos(expr);
        assert_eq!(expected_warnings, warnings.as_slice(), "{name}: warnings");
        assert_eq!(expected_infos, infos.as_slice(), "{name}: infos");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestSubQueryHistogramsCopy
fn test_sub_query_histograms_copy() {
    let load = "load 2m
  http_request_duration_seconds{pod=\"nginx-1\"} {{schema:0 count:110 sum:818.00 buckets:[1 14 95]}}+{{schema:0 count:110 buckets:[1 14 95]}}x20
  http_request_duration_seconds{pod=\"nginx-2\"} {{schema:0 count:210 sum:1598.00 buckets:[1 19 190]}}+{{schema:0 count:210 buckets:[1 19 190]}}x30
";
    let engine = engine();
    for _ in 0..100 {
        let (_, queryable) = loaded(load);
        let q = engine
            .new_range_query(
                queryable,
                None,
                "min_over_time({__name__=\"http_request_duration_seconds\"}[1h:1m])",
                0,
                144_000,
                3_000,
            )
            .unwrap();
        assert!(q.exec().error().is_none());
        q.close();
    }
    for _ in 0..100 {
        let (_, queryable) = loaded(load);
        let q = engine
            .new_range_query(
                queryable,
                None,
                "rate({__name__=\"http_request_duration_seconds\"}[3m])",
                0,
                144_000,
                3_000,
            )
            .unwrap();
        let result = q.exec();
        assert!(result.error().is_none());
        let matrix = match result.value.unwrap() {
            Value::Matrix(m) => m,
            other => panic!("expected matrix, got {other:?}"),
        };
        for series in matrix {
            for point in series.histograms {
                assert!(!point.h.positive_buckets.is_empty());
            }
        }
        q.close();
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestTypeAndUnitMetadataLabelsInFunctionsAndMatching
fn test_type_and_unit_metadata_labels_in_functions_and_matching() {
    let (_, queryable) = loaded(
        "load 1m
  hist_metric{__type__=\"histogram\", __unit__=\"seconds\", job=\"api\"} {{schema:1 sum:10 count:5 buckets:[1 2 2]}}
  lhs_metric{__type__=\"counter\", __unit__=\"requests\", job=\"api\", instance=\"0\"} 10
  rhs_metric{__type__=\"gauge\", __unit__=\"seconds\", job=\"only-rhs\", instance=\"1\"} 20
  target_info{__type__=\"info\", job=\"api\", instance=\"0\", env=\"prod\"} 1
",
    );
    for delayed_name_removal in [false, true] {
        let engine = Engine::new(EngineOpts {
            max_samples: 10_000,
            timeout: Duration::from_secs(300),
            enable_delayed_name_removal: delayed_name_removal,
            enable_type_and_unit_labels: true,
            enable_experimental_functions: true,
            enable_binop_fill_modifiers: true,
            ..EngineOpts::default()
        });
        for (expr, expected) in [
            ("histogram_count(hist_metric)", "{job=\"api\"} => 5 @[0]"),
            ("histogram_sum(hist_metric)", "{job=\"api\"} => 10 @[0]"),
            (
                "absent(nonexistent{__type__=\"counter\", __unit__=\"seconds\", job=\"api\"})",
                "{job=\"api\"} => 1 @[0]",
            ),
            (
                "sum without (instance) (lhs_metric)",
                "{job=\"api\"} => 10 @[0]",
            ),
            (
                "lhs_metric > ignoring(instance) fill_left(100) rhs_metric",
                "{job=\"only-rhs\"} => 100 @[0]",
            ),
            (
                "info(sum by (job, instance) (lhs_metric))",
                "{env=\"prod\", instance=\"0\", job=\"api\"} => 10 @[0]",
            ),
        ] {
            let value = instant(&engine, queryable.clone(), expr, 0);
            assert_eq!(expected, format_value(&value), "{expr}");
        }
    }
}

fn format_value(value: &Value) -> String {
    match value {
        Value::Vector(samples) => samples
            .iter()
            .map(|sample| {
                let metric = sample.metric.to_string();
                format!("{metric} => {} @[{}]", sample.f, sample.t)
            })
            .collect::<Vec<_>>()
            .join("\n"),
        other => format!("{other:?}"),
    }
}

#[test]
fn test_quantile_aggregation_ignores_histogram_samples() {
    let (_, queryable) = loaded(
        r#"load 1m
  data{group="a", instance="1"} 1
  data{group="a", instance="2"} 3
  data{group="a", instance="3"} {{schema:0 count:4 sum:10 buckets:[1 2 1]}}
  data{group="b", instance="1"} {{schema:0 count:4 sum:10 buckets:[1 2 1]}}
"#,
    );
    let engine = engine();
    let value = instant(
        &engine,
        queryable,
        "quantile by (group) (0.5, data)",
        60_000,
    );
    let got: Vec<(String, f64)> = as_vector(value)
        .into_iter()
        .map(|sample| (sample.metric.to_string(), sample.f))
        .collect();
    assert_eq!(vec![(r#"{group="a"}"#.to_string(), 2.0)], got);
}

#[test]
fn test_count_values_without_grouping_drops_metric_name_type_and_unit() {
    let (_, queryable) = loaded(
        r#"load 1m
  data{job="a", instance="1"} 1
  data{job="b", instance="2"} 1
"#,
    );
    let engine = engine();
    let value = instant(
        &engine,
        queryable,
        r#"count_values without (instance) ("value", data)"#,
        60_000,
    );
    let mut got: Vec<String> = as_vector(value)
        .into_iter()
        .map(|sample| sample.metric.to_string())
        .collect();
    got.sort();
    assert_eq!(
        vec![r#"{job="a", value="1"}"#, r#"{job="b", value="1"}"#],
        got
    );
}

#[test]
fn sort_family_range_query_emits_exactly_one_warning() {
    for func in ["sort", "sort_desc"] {
        let expr = format!("{func}(metric)");
        let (_, queryable) = loaded("load 1m\n  metric{a=\"1\"} 1 2 3\n  metric{a=\"2\"} 4 5 6");
        let engine = Engine::new(EngineOpts {
            max_samples: 10_000,
            timeout: Duration::from_secs(600),
            ..EngineOpts::default()
        });
        let query = engine
            .new_range_query(queryable, None, &expr, 60_000, 120_000, 60_000)
            .unwrap_or_else(|e| panic!("{expr}: {e}"));
        let mut result = query.exec();
        assert!(result.error().is_none(), "{expr}: {:?}", result.error());
        let warnings = result.warnings.warnings(&expr);
        assert_eq!(1, warnings.len(), "{expr}: {warnings:?}");
        assert!(warnings[0].contains("sort is ineffective for range queries"));
    }
}
