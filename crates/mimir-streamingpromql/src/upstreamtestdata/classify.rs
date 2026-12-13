//! Query-building classification used by the upstream testdata tooling.

use crate::compat::{CompatContext, EngineError, QueryEngine, NOT_SUPPORTED_BY_STREAMING_ENGINE};

use super::parse_eval;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuildResult {
    NotEval,
    Ok,
    Unsupported,
    Error,
}

pub trait CloseQuery {
    fn close(&mut self);
}

/// Parses eval_line and tries to build its query against engine, reporting
/// whether the streaming engine supports it. The returned error is the build
/// error for Unsupported and Error results.
pub fn classify_eval<E>(engine: &mut E, eval_line: &str) -> (BuildResult, Option<EngineError>)
where
    E: QueryEngine,
    E::Query: CloseQuery,
{
    let (expr, is_instant, ok) = parse_eval(eval_line);
    if !ok {
        return (BuildResult::NotEval, None);
    }

    let ctx = CompatContext::background();
    let result = if is_instant {
        engine.new_instant_query(&ctx, &expr)
    } else {
        engine.new_range_query(&ctx, &expr, 0, 1000, 1)
    };

    match result {
        Ok(mut query) => {
            query.close();
            (BuildResult::Ok, None)
        }
        Err(err) => {
            if error_is_not_supported(&err) {
                (BuildResult::Unsupported, Some(err))
            } else {
                (BuildResult::Error, Some(err))
            }
        }
    }
}

fn error_is_not_supported(err: &EngineError) -> bool {
    match err {
        EngineError::NotSupported(_) => true,
        EngineError::Other(message) => message.contains(NOT_SUPPORTED_BY_STREAMING_ENGINE),
    }
}
