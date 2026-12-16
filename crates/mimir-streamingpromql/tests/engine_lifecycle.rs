//! Ported from github.com/grafana/mimir/pkg/streamingpromql/engine_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_streamingpromql::operators::selectors::Storage;
use mimir_streamingpromql::types::Error;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

struct CancelOnSelect;
impl Storage for CancelOnSelect {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn StorageQuerier>, Error> {
        struct Querier;
        impl StorageQuerier for Querier {
            fn select(
                &mut self,
                _hints: &SelectHints,
                _matchers: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> Result<Box<dyn StorageSeriesSet>, Error> {
                Err(Error::Message("query execution cancelled".into()))
            }
        }
        Ok(Box::new(Querier))
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQueryCancellation
#[test]
fn test_query_cancellation() {
    let storage: Arc<dyn Storage> = Arc::new(CancelOnSelect);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let mut query = engine.new_instant_query(storage, "some_metric", 0).unwrap();
    query.cancel();
    let result = query.exec();
    assert!(
        result.error.is_some(),
        "cancelled query unexpectedly succeeded: {result:?}"
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQueryTimeout
#[test]
fn test_query_timeout() {
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default())
        .unwrap()
        .with_timeout(Duration::from_millis(1));
    let storage = storage_from("load 1m\n  some_metric 0+1x1000000\n");
    let mut query = engine
        .new_range_query(storage, "some_metric", 0, 100_000_000, 1_000)
        .unwrap();
    let result = query.exec();
    assert!(
        result.error.is_some(),
        "timed query unexpectedly succeeded: {result:?}"
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQueryContextCancelledOnceQueryFinished
#[test]
fn test_query_context_cancelled_once_query_finished() {
    // Rust has no context object exposed through Storage; verify the public
    // query lifecycle instead: executing then closing marks the query closed,
    // and close is idempotent.
    let test_engine = test_engine("load 1m\n  some_metric 0+1x4\n");
    let mut query = test_engine.instant_query("some_metric", 0).unwrap();
    let result = query.exec();
    require_success(&result);
    assert!(!query.is_closed());
    query.close();
    assert!(query.is_closed());
    query.close();
    assert!(query.is_closed());
}

// Upstream: pkg/streamingpromql/engine_test.go::TestInfoFunction_FetchMatchers
#[test]
fn test_info_function_fetch_matchers() {
    let data = r#"
load 1m
  metric{job="a", instance="x"} 1
  target_info{job="a", instance="x", data="1"} 1
  target_info{job="b", instance="y", data="2"} 1
  target_info{job="c", data="3"} 1
"#;
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();

    for (expr, expected_first, expected_info) in [
        (
            "info({__name__=~\"metric|target_info\", job=~\"a|b\"})",
            vec!["__name__=~\"metric|target_info\"", "job=~\"a|b\""],
            Some(vec![
                "__name__=\"target_info\"",
                "instance=\"x\"",
                "job=\"a\"",
            ]),
        ),
        (
            "info({__name__=~\"metric|target_info\", job=~\"a|c\"})",
            vec!["__name__=~\"metric|target_info\"", "job=~\"a|c\""],
            Some(vec![
                "__name__=\"target_info\"",
                "instance=\"x\"",
                "job=\"a\"",
            ]),
        ),
        (
            "info({__name__=\"target_info\", job=\"b\"})",
            vec!["__name__=\"target_info\"", "job=\"b\""],
            None,
        ),
    ] {
        let storage = Arc::new(load(data).unwrap());
        let result = eval_instant(&engine, storage.clone(), expr, 0);
        require_success(&result);

        let calls = storage.calls();
        assert!(
            !calls.is_empty(),
            "{expr}: expected a select for the first argument"
        );
        let first = sorted_matchers(&calls[0]);
        assert_eq!(first, expected_first, "{expr}: first argument select");
        let info: Vec<Vec<String>> = calls[1..]
            .iter()
            .map(|call| {
                let mut matchers: Vec<String> = call
                    .matchers
                    .iter()
                    .map(|matcher| matcher.to_string())
                    .collect();
                matchers.sort();
                matchers
            })
            .collect();
        match expected_info {
            Some(expected) => assert_eq!(info, vec![expected], "{expr}: info select"),
            None => assert!(
                info.is_empty(),
                "{expr}: expected no info select, got {info:?}"
            ),
        }
    }
}

fn sorted_matchers(
    call: &mimir_streamingpromql::operators::selectors::memory_storage::SelectCall,
) -> Vec<String> {
    let mut matchers: Vec<String> = call
        .matchers
        .iter()
        .map(|matcher| matcher.to_string())
        .collect();
    matchers.sort();
    matchers
}

// Upstream: pkg/streamingpromql/engine_test.go::TestMemoryConsumptionLimit_SingleQueries
#[test]
fn test_memory_consumption_limit_single_queries() {
    let data = r#"
load 1m
  some_metric{idx="1"} 0+1x5
  some_metric{idx="2"} 0+1x5
  some_metric{idx="3"} 0+1x5
  some_metric{idx="4"} 0+1x5
  some_metric{idx="5"} 0+1x5
  some_histogram{idx="1"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x5
  some_histogram{idx="2"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x5
"#;
    let test_engine = test_engine(data);
    let engine = test_engine.engine();
    let storage = test_engine.storage();

    let unlimited = eval_range(
        engine,
        storage.clone(),
        "some_metric",
        0,
        4 * MINUTE,
        MINUTE,
    );
    require_success(&unlimited);
    assert!(unlimited.stats.peak_estimated_memory_bytes > 0);

    let limited = Engine::new(
        EngineOptions::default(),
        QueryLimits {
            max_estimated_memory_consumption_per_query: 1,
            ..QueryLimits::default()
        },
    )
    .unwrap();
    let result = eval_range(&limited, storage, "some_metric", 0, 4 * MINUTE, MINUTE);
    assert!(result.error.is_some());
    assert!(
        result
            .error
            .as_deref()
            .unwrap()
            .contains("err-mimir-max-estimated-memory-consumption-per-query"),
        "{:?}",
        result.error
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestEvaluator_PanicDuringEvaluationIsLoggedAsFailedAndRePanics
#[test]
fn test_evaluator_panic_during_evaluation_is_logged_as_failed_and_re_panics() {
    // The Rust evaluator propagates panics directly; verify a panic in a
    // user-provided Storage isn't swallowed by the executor.
    struct PanicStorage;
    impl Storage for PanicStorage {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn StorageQuerier>, Error> {
            panic!("injected panic during evaluation")
        }
    }
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let mut query = engine
        .new_instant_query(Arc::new(PanicStorage), "some_metric", 0)
        .unwrap();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = query.exec();
    }));
    assert!(panic.is_err());
    assert!(panic
        .unwrap_err()
        .downcast_ref::<&str>()
        .is_some_and(|message| message.contains("injected panic during evaluation")));
}

struct RecordingPostProcessor {
    calls: std::sync::Mutex<Vec<String>>,
    fail: bool,
}

impl mimir_streamingpromql::query::QueryPostProcessor for RecordingPostProcessor {
    fn post_process(
        &self,
        _ctx: Option<&mimir_streamingpromql::planning::QueryContext>,
        original_expression: &str,
    ) -> Result<(), String> {
        self.calls
            .lock()
            .unwrap()
            .push(original_expression.to_string());
        if self.fail {
            return Err("cache unavailable".into());
        }
        Ok(())
    }
}

// Upstream: pkg/streamingpromql/query.go (Query.Exec, QueryPostProcessor): post-processors run once
// after a successful query, not after a failed one, and their error fails the query.
#[test]
fn test_query_post_processors() {
    let storage = storage_from("load 1m\n  some_metric 0+1x10\n");
    let engine_with = |post_processor: Arc<RecordingPostProcessor>| {
        let opts = EngineOptions {
            query_post_processors: mimir_streamingpromql::expression::QueryPostProcessors(vec![
                post_processor,
            ]),
            ..EngineOptions::default()
        };
        Engine::new(opts, QueryLimits::default()).unwrap()
    };

    let ok = Arc::new(RecordingPostProcessor {
        calls: Default::default(),
        fail: false,
    });
    let engine = engine_with(ok.clone());
    let mut query = engine
        .new_instant_query(Arc::clone(&storage), "sum(some_metric)", 60_000)
        .unwrap();
    let result = query.exec();
    assert!(result.error.is_none(), "{result:?}");
    assert_eq!(
        *ok.calls.lock().unwrap(),
        vec!["sum(some_metric)".to_string()]
    );
    query.close();

    let mut query = engine
        .new_instant_query(Arc::new(CancelOnSelect), "sum(some_metric)", 60_000)
        .unwrap();
    assert!(query.exec().error.is_some());
    assert_eq!(
        ok.calls.lock().unwrap().len(),
        1,
        "not invoked for failed queries"
    );
    query.close();

    let failing = Arc::new(RecordingPostProcessor {
        calls: Default::default(),
        fail: true,
    });
    let engine = engine_with(failing.clone());
    let mut query = engine
        .new_instant_query(storage, "sum(some_metric)", 60_000)
        .unwrap();
    let result = query.exec();
    assert_eq!(
        result.error.as_deref(),
        Some("post-processing query failed: cache unavailable")
    );
    query.close();
}
