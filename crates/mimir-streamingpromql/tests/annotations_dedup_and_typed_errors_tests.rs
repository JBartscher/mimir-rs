//! Regression tests: sort-in-range-query warning must not be emitted twice, and the typed
//! NotSupported error API must not classify storage errors as unsupported queries.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::compat::EngineError;
use mimir_streamingpromql::engine::{Engine, EngineOptions, QueryLimits};
use mimir_streamingpromql::operators::selectors::{Storage, StorageQuerier};
use mimir_streamingpromql::optimize::plan::splitandcache::cache::{
    decode_annotations, encode_annotations, CachedAnnotations,
};
use mimir_streamingpromql::types::annotations::{
    new_sort_in_range_query_warning, Annotation, AnnotationKind, Annotations,
};
use mimir_streamingpromql::types::Error;

const RENDERED: &str =
    "PromQL warning: sort is ineffective for range queries since results are always ordered by labels (1:1)";

fn merged() -> Annotations {
    let mut cached = Annotations::new();
    cached.add(Annotation::rendered(AnnotationKind::Warning, RENDERED));
    let mut live = Annotations::new();
    live.add(new_sort_in_range_query_warning(PositionRange {
        start: 0,
        end: 18,
    }));
    let mut all = Annotations::new();
    all.merge(&cached);
    all.merge(&live);
    all
}

#[test]
fn rendered_and_live_sort_warning_are_both_kept_like_upstream() {
    let all = merged();
    let (warnings, infos) = all.as_strings("sort_desc(metric)", 0, 0);
    assert_eq!(vec![RENDERED.to_string(), RENDERED.to_string()], warnings);
    assert!(infos.is_empty());

    let (warnings, _) = all.as_strings("sort_desc(metric)", 1, 0);
    assert_eq!(
        vec![
            RENDERED.to_string(),
            "1 more warning annotations omitted".to_string()
        ],
        warnings
    );
}

#[test]
fn cold_and_cached_only_sort_warning_render_once() {
    let mut live = Annotations::new();
    live.add(new_sort_in_range_query_warning(PositionRange {
        start: 0,
        end: 18,
    }));
    let (warnings, _) = live.as_strings("sort_desc(metric)", 0, 0);
    assert_eq!(vec![RENDERED.to_string()], warnings);

    let mut cached = Annotations::new();
    cached.add(Annotation::rendered(AnnotationKind::Warning, RENDERED));
    let (warnings, _) = cached.as_strings("sort_desc(metric)", 0, 0);
    assert_eq!(vec![RENDERED.to_string()], warnings);
}

#[test]
fn decode_annotations_does_not_rerender_position() {
    let cached = CachedAnnotations {
        warnings: vec![RENDERED.to_string()],
        infos: vec!["PromQL info: x (1:1)".to_string()],
    };
    let decoded = decode_annotations(&cached);
    let (warnings, infos) = decoded.as_strings("sort_desc(metric)", 0, 0);
    assert_eq!(vec![RENDERED.to_string()], warnings);
    assert_eq!(vec!["PromQL info: x (1:1)".to_string()], infos);

    let encoded = encode_annotations(&merged(), "sort_desc(metric)");
    assert_eq!(
        vec![RENDERED.to_string(), RENDERED.to_string()],
        encoded.warnings
    );
}

struct FailingStorage;

impl Storage for FailingStorage {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn StorageQuerier>, Error> {
        Err(Error::Message(
            "not supported by streaming engine: 'fill' modifier with __name__ in the 'on' clause"
                .into(),
        ))
    }
}

fn engine() -> Engine {
    Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap()
}

#[test]
fn typed_instant_query_not_supported() {
    let storage: Arc<dyn Storage> = Arc::new(FailingStorage);
    let err = engine()
        .new_instant_query_typed(storage.clone(), "up + on(__name__) fill(0) up", 0)
        .err()
        .expect("must fail");
    assert_eq!(
        EngineError::NotSupported("'fill' modifier with __name__ in the 'on' clause".into()),
        err
    );
    assert_eq!(
        "not supported by streaming engine: 'fill' modifier with __name__ in the 'on' clause",
        err.to_string()
    );
    let legacy = engine()
        .new_instant_query(storage, "up + on(__name__) fill(0) up", 0)
        .err()
        .unwrap();
    assert_eq!(err.to_string(), legacy);
}

#[test]
fn typed_range_query_not_supported_and_parse_error_is_other() {
    let storage: Arc<dyn Storage> = Arc::new(FailingStorage);
    let err = engine()
        .new_range_query_typed(
            storage.clone(),
            "up + on(__name__) fill(0) up",
            0,
            60_000,
            15_000,
        )
        .err()
        .expect("must fail");
    assert_eq!(
        EngineError::NotSupported("'fill' modifier with __name__ in the 'on' clause".into()),
        err
    );

    let err = engine()
        .new_instant_query_typed(storage.clone(), "up +", 0)
        .err()
        .expect("must fail");
    assert!(matches!(err, EngineError::Other(_)), "{err:?}");
    let err = engine()
        .new_range_query_typed(storage, "up +", 0, 60_000, 15_000)
        .err()
        .expect("must fail");
    assert!(matches!(err, EngineError::Other(_)), "{err:?}");
}

#[test]
fn storage_error_with_unsupported_text_is_not_not_supported() {
    let storage: Arc<dyn Storage> = Arc::new(FailingStorage);
    let mut query = engine()
        .new_instant_query_typed(storage, "up", 0)
        .map_err(|e| e.to_string())
        .expect("planning succeeds");
    let res = query.exec();
    assert!(res.error.is_some());
    assert!(res.not_supported_reason().is_none());
}
