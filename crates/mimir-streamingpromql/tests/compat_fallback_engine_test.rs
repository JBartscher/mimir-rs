#![allow(clippy::unwrap_used)]
use std::cell::RefCell;
use std::rc::Rc;

use mimir_streamingpromql::compat::{
    CompatContext, EngineError, EngineWithFallback, QueryEngine, FALLBACK_FORCED_BY_HTTP_HEADER,
};

type TestFallback = EngineWithFallback<FakeEngine, FakeEngine>;

#[derive(Clone, Debug, PartialEq, Eq)]
struct FakeQuery(&'static str);

#[derive(Clone, Debug)]
struct FakeEngine {
    query: FakeQuery,
    calls: Rc<RefCell<Vec<String>>>,
    behavior: fn(&str) -> Result<(), EngineError>,
}

impl QueryEngine for FakeEngine {
    type Query = FakeQuery;
    fn new_instant_query(
        &mut self,
        _ctx: &CompatContext,
        expr: &str,
    ) -> Result<FakeQuery, EngineError> {
        self.calls.borrow_mut().push(format!("instant:{expr}"));
        (self.behavior)(expr)?;
        Ok(self.query.clone())
    }

    fn new_range_query(
        &mut self,
        _ctx: &CompatContext,
        expr: &str,
        _start_ms: i64,
        _end_ms: i64,
        _interval_ms: i64,
    ) -> Result<FakeQuery, EngineError> {
        self.calls.borrow_mut().push(format!("range:{expr}"));
        (self.behavior)(expr)?;
        Ok(self.query.clone())
    }
}

fn limited(expr: &str) -> Result<(), EngineError> {
    match expr {
        "a_supported_expression" => Ok(()),
        "an_invalid_expression" => Err(EngineError::Other("the query is invalid".to_string())),
        _ => Err(EngineError::NotSupported(
            "this expression is not supported".to_string(),
        )),
    }
}

fn all(_expr: &str) -> Result<(), EngineError> {
    Ok(())
}

type Calls = Rc<RefCell<Vec<String>>>;
type EnginePair = (FakeEngine, Calls, FakeEngine, Calls);

fn engines() -> EnginePair {
    let preferred_calls = Rc::new(RefCell::new(Vec::new()));
    let fallback_calls = Rc::new(RefCell::new(Vec::new()));
    (
        FakeEngine {
            query: FakeQuery("query from preferred engine"),
            calls: preferred_calls.clone(),
            behavior: limited,
        },
        preferred_calls,
        FakeEngine {
            query: FakeQuery("query from fallback engine"),
            calls: fallback_calls.clone(),
            behavior: all,
        },
        fallback_calls,
    )
}

fn check_instant(
    engine: &mut TestFallback,
    ctx: &CompatContext,
    expr: &str,
) -> Result<FakeQuery, EngineError> {
    engine.new_instant_query(ctx, expr)
}

fn check_range(
    engine: &mut TestFallback,
    ctx: &CompatContext,
    expr: &str,
) -> Result<FakeQuery, EngineError> {
    engine.new_range_query(ctx, expr, 0, 1, 1)
}

fn exercise(
    generate: fn(&mut TestFallback, &CompatContext, &str) -> Result<FakeQuery, EngineError>,
) {
    let ctx = CompatContext::background();
    let (preferred, preferred_calls, fallback, fallback_calls) = engines();
    let mut engine = EngineWithFallback::new(preferred, fallback, None);
    let query = generate(&mut engine, &ctx, "a_supported_expression").unwrap();
    assert_eq!(FakeQuery("query from preferred engine"), query);
    assert!(fallback_calls.borrow().is_empty());
    assert_eq!(1.0, engine.supported_queries().unwrap().get());
    assert_eq!(1, preferred_calls.borrow().len());

    let (preferred, _, fallback, fallback_calls) = engines();
    let mut engine = EngineWithFallback::new(preferred, fallback, None);
    let query = generate(&mut engine, &ctx, "a_non_supported_expression").unwrap();
    assert_eq!(FakeQuery("query from fallback engine"), query);
    assert_eq!(1, fallback_calls.borrow().len());
    assert_eq!(
        1.0,
        engine
            .unsupported_queries()
            .unwrap()
            .with_label_values(&["this expression is not supported"])
            .get()
    );

    let (preferred, _, fallback, fallback_calls) = engines();
    let mut engine = EngineWithFallback::new(preferred, fallback, None);
    let err = generate(&mut engine, &ctx, "an_invalid_expression").unwrap_err();
    assert_eq!(EngineError::Other("the query is invalid".to_string()), err);
    assert!(fallback_calls.borrow().is_empty());

    let (preferred, _, fallback, fallback_calls) = engines();
    let mut engine = EngineWithFallback::new(preferred, fallback, None);
    let ctx = ctx.with_force_fallback_enabled();
    let query = generate(&mut engine, &ctx, "a_supported_expression").unwrap();
    assert_eq!(FakeQuery("query from fallback engine"), query);
    assert_eq!(1, fallback_calls.borrow().len());
    assert_eq!(
        1.0,
        engine
            .unsupported_queries()
            .unwrap()
            .with_label_values(&[FALLBACK_FORCED_BY_HTTP_HEADER])
            .get()
    );
}

// Upstream: pkg/streamingpromql/compat/fallback_engine_test.go::TestEngineWithFallback
#[test]
fn test_engine_with_fallback() {
    exercise(check_instant);
    exercise(check_range);
}
