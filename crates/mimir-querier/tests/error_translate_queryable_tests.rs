#![allow(warnings)]

//! Tests for pkg/querier/error_translate_queryable.go.

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;

use mimir_common::errors::{ContextError, ErrorWithStatus};
use mimir_config::limits::LimitError;
use mimir_promql::engine::EngineError;
use mimir_proto::grpcutilpb;
use mimir_querier::error_translate_queryable::{
    translate_to_promql_api_error, ErrorTranslateQueryable, ErrorTranslateSeriesSet,
};
use mimir_storage::lazyquery::{Annotations, Context, LabelHints, Querier, Queryable, SelectHints};
use mimir_storage::series::{ConcreteSeries, Labels, SeriesSet, ValueType};
use mimir_tsdb::matcher::LabelMatcher;

#[derive(Debug)]
struct Wrapped(Box<dyn StdError + Send + Sync>);

impl fmt::Display for Wrapped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "wrapped error: {}", self.0)
    }
}

impl StdError for Wrapped {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(self.0.as_ref())
    }
}

#[derive(Debug)]
struct Plain(String);

impl fmt::Display for Plain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for Plain {}

fn httpgrpc_status(code: i32, message: &str) -> tonic::Status {
    grpcutilpb::status_with_http_response(
        &mimir_proto::httpgrpcpb::HttpResponse {
            code,
            headers: Vec::new(),
            body: message.as_bytes().to_vec().into(),
        },
        message,
    )
}

fn translated_status(err: &(dyn StdError + 'static)) -> u16 {
    translate_to_promql_api_error(err).status_code()
}

// Upstream: pkg/querier/error_translate_queryable_test.go::TestApiStatusCodes
#[test]
fn test_api_status_codes() {
    let cases: Vec<(&str, Box<dyn StdError + 'static>, &str, u16)> = vec![
        (
            "some random error",
            Box::new(Plain("some random error".into())),
            "some random error",
            500,
        ),
        (
            "limit exceeded",
            Box::new(LimitError("limit exceeded".into())),
            "limit exceeded",
            422,
        ),
        (
            "too many samples",
            Box::new(EngineError::TooManySamples),
            "too many samples",
            422,
        ),
        (
            "query canceled",
            Box::new(EngineError::QueryCanceled),
            "query was canceled",
            499,
        ),
        (
            "query timeout",
            Box::new(EngineError::QueryTimeout),
            "query timed out",
            503,
        ),
        (
            "http 400",
            Box::new(httpgrpc_status(400, "test string")),
            "test string",
            422,
        ),
        (
            "http 404",
            Box::new(httpgrpc_status(404, "not found")),
            "not found",
            422,
        ),
        (
            "http 505",
            Box::new(httpgrpc_status(505, "test")),
            "test",
            500,
        ),
        (
            "deadline exceeded",
            Box::new(ContextError::DeadlineExceeded),
            "context deadline exceeded",
            500,
        ),
        (
            "context canceled",
            Box::new(ContextError::Canceled),
            "context canceled",
            499,
        ),
        (
            "wrapped http 400",
            Box::new(Wrapped(Box::new(httpgrpc_status(400, "test string")))),
            "test string",
            422,
        ),
        (
            "http 503",
            Box::new(httpgrpc_status(503, "test")),
            "test",
            503,
        ),
    ];

    for (name, err, expected_message, expected_code) in cases {
        assert_eq!(translated_status(err.as_ref()), expected_code, "{name}");
        assert!(
            err.to_string().contains(expected_message),
            "{name}: '{}' does not contain '{expected_message}'",
            err
        );
    }
}

struct FailingQueryable {
    err: Box<dyn StdError + Send + Sync>,
}

impl Queryable for FailingQueryable {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
        Err(self.err.to_string())
    }
}

struct FailingQuerier {
    err: String,
}

impl Querier for FailingQuerier {
    fn select(
        &self,
        _ctx: &Context,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        Box::new(ErrorSeriesSet(self.err.clone()))
    }

    fn label_values(
        &self,
        _ctx: &Context,
        _name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        Err(self.err.clone())
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        Err(self.err.clone())
    }

    fn close(&self) -> Result<(), String> {
        Ok(())
    }
}

struct ErrorSeriesSet(String);

impl mimir_storage::series::SeriesSet for ErrorSeriesSet {
    fn next(&mut self) -> bool {
        false
    }

    fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
        None
    }

    fn err(&self) -> Option<String> {
        Some(self.0.clone())
    }

    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

#[test]
fn test_error_translate_queryable_applies_translation_to_queryable_error() {
    let queryable = ErrorTranslateQueryable::new(Arc::new(FailingQueryable {
        err: Box::new(LimitError("limit exceeded".into())),
    }));
    let err = queryable.querier(0, 1).err().expect("expected error");
    assert!(err.contains("limit exceeded"), "{err}");
}

#[test]
fn test_error_translate_querier_translates_series_set_error() {
    let querier = mimir_querier::error_translate_queryable::ErrorTranslateQuerier {
        inner: Box::new(FailingQuerier {
            err: "limit exceeded".into(),
        }),
        translate: Arc::new(translate_to_promql_api_error),
    };
    let mut set: Box<dyn SeriesSet> = Box::new(ErrorTranslateSeriesSet {
        inner: querier.select(&Context::background(), false, None, &[]),
        translate: Arc::new(translate_to_promql_api_error),
    });
    assert!(!set.next());
    assert_eq!(set.err().as_deref(), Some("limit exceeded"));
}

#[test]
fn test_error_translate_iterator_translates_error() {
    struct ErrorIterator;

    impl mimir_storage::series::SeriesIterator for ErrorIterator {
        fn next(&mut self) -> ValueType {
            ValueType::None
        }

        fn seek(&mut self, _timestamp: i64) -> ValueType {
            ValueType::None
        }

        fn at(&self) -> (i64, f64) {
            (0, 0.0)
        }

        fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
            (0, Default::default())
        }

        fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
            (0, Default::default())
        }

        fn at_t(&self) -> i64 {
            0
        }

        fn err(&self) -> Option<String> {
            Some("query timed out".into())
        }
    }

    use mimir_storage::series::SeriesIterator as _;
    let mut iter = ErrorIterator;
    assert_eq!(iter.next(), ValueType::None);
    assert_eq!(iter.err().as_deref(), Some("query timed out"));
    let _ = ConcreteSeries::new(Labels::from_strings(&[]), Vec::new(), Vec::new());
}

#[test]
fn test_last_error_classification_matches_translated_error() {
    use mimir_querier::error_translate_queryable::{
        clear_last_error_classification, take_last_error_classification,
    };
    clear_last_error_classification();
    let translate: Arc<mimir_querier::error_translate_queryable::ErrTranslateFn> =
        Arc::new(translate_to_promql_api_error);
    let err = mimir_querier::error_translate_queryable::ErrorTranslateSeriesSet {
        inner: Box::new(ErrorSeriesSet("some random error".into())),
        translate,
    }
    .err()
    .expect("translated error");
    assert_eq!(err, "some random error");
    let classification = take_last_error_classification().expect("classification");
    assert_eq!(classification.status, 500);
    assert_eq!(classification.error_type, "internal");
    assert!(take_last_error_classification().is_none());
}

#[test]
fn test_last_error_classification_is_not_shared_between_concurrent_queries() {
    use mimir_querier::error_translate_queryable::{
        clear_last_error_classification, take_last_error_classification,
    };
    let translate: Arc<mimir_querier::error_translate_queryable::ErrTranslateFn> =
        Arc::new(translate_to_promql_api_error);
    clear_last_error_classification();
    let _ = mimir_querier::error_translate_queryable::ErrorTranslateSeriesSet {
        inner: Box::new(ErrorSeriesSet("store-gateway unavailable".into())),
        translate,
    }
    .err();
    std::thread::spawn(|| {
        clear_last_error_classification();
        assert!(take_last_error_classification().is_none());
    })
    .join()
    .unwrap();
    let classification =
        take_last_error_classification().expect("classification survives other queries");
    assert_eq!(classification.error_type, "internal");
}

const BUCKET_INDEX_TOO_OLD_MSG: &str =
    "the bucket index is too old (err-mimir-bucket-index-too-old)";

fn store_consistency_message() -> String {
    mimir_querier::blocks_store_queryable::new_store_consistency_check_failed_error(&[
        ulid::Ulid::new(),
    ])
    .to_string()
}

#[test]
fn test_store_consistency_check_failed_is_internal_500() {
    let err = mimir_querier::blocks_store_queryable::new_store_consistency_check_failed_error(&[
        ulid::Ulid::new(),
    ]);
    let translated = translate_to_promql_api_error(&err);
    assert!(matches!(
        translated,
        mimir_querier::error_translate_queryable::PromqlApiError::Storage(_)
    ));
    assert_eq!(translated.status_code(), 500);
    assert_eq!(translated.error_type(), "internal");
    let expected = format!(
        "{{\"status\":\"error\",\"errorType\":\"internal\",\"error\":{}}}",
        serde_json::to_string(&err.to_string()).unwrap()
    );
    assert_eq!(translated.to_json(), expected);
}

#[test]
fn test_classify_error_string_non_limit_mimir_errors_are_internal() {
    use mimir_querier::error_translate_queryable::classify_error_string;
    for msg in [
        store_consistency_message(),
        BUCKET_INDEX_TOO_OLD_MSG.to_string(),
    ] {
        let c = classify_error_string(&msg);
        assert_eq!(c.status_code(), 500, "{msg}");
        assert_eq!(c.error_type(), "internal", "{msg}");
    }
}

#[test]
fn test_classify_error_string_limit_errors_still_execution() {
    use mimir_querier::error_translate_queryable::{classify_error_string, PromqlApiError};
    for msg in [
        "the query exceeded the maximum number of series (err-mimir-max-series-per-query)",
        "the query exceeded the maximum number of chunks (err-mimir-max-chunks-per-query)",
        "the query time range exceeds the limit (err-mimir-max-query-length)",
    ] {
        let c = classify_error_string(msg);
        assert!(matches!(c, PromqlApiError::LimitExceeded(_)), "{msg}");
        assert_eq!(c.status_code(), 422);
        assert_eq!(c.error_type(), "execution");
    }
}

#[test]
fn test_error_translate_queryable_string_boundary_non_limit_mimir_errors() {
    use mimir_querier::error_translate_queryable::{
        clear_last_error_classification, take_last_error_classification,
    };
    for (msg, status, kind) in [
        (store_consistency_message(), 500u16, "internal"),
        (BUCKET_INDEX_TOO_OLD_MSG.to_string(), 500, "internal"),
        (
            "exceeded (err-mimir-max-series-per-query)".to_string(),
            422,
            "execution",
        ),
    ] {
        clear_last_error_classification();
        let queryable = ErrorTranslateQueryable::new(Arc::new(FailingQueryable {
            err: Box::new(Plain(msg.clone())),
        }));
        let _ = queryable.querier(0, 1).err().expect("expected error");
        let c = take_last_error_classification().expect("classification");
        assert_eq!(c.status, status, "{msg}");
        assert_eq!(c.error_type, kind, "{msg}");
    }
}
