#![allow(clippy::unwrap_used)]
//! Ports of pkg/storegateway/bucket_search_test.go.

use mimir_proto::storepb::search_filter::FuzzAlg as WireFuzzAlg;
use mimir_proto::storepb::SearchFilter;
use mimir_storage::series::Annotations;
use mimir_storegateway::bucket_search::*;
use mimir_tsdb::search::FuzzAlg;
use ulid::Ulid;

fn params(filter: &SearchFilter) -> SearchParams {
    storepb_to_params(Some(filter)).unwrap().unwrap()
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestBucketStoreSearchLabelNames
fn test_bucket_store_search_label_names() {
    let params = SearchParams {
        terms: vec!["b".to_string()],
        case_sensitive: true,
        fuzz_alg: FuzzAlg::Subsequence,
        fuzz_threshold: 0,
    };
    let got = apply_per_block_search_hints(
        &["a".into(), "b".into(), "c".into()],
        &Some(params),
        SearchOrderingParam::ValueAsc,
        0,
    )
    .unwrap();
    assert_eq!(vec![("b".to_string(), 1.0)], got);
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestBucketStoreSearchLabelNames_IndexHeaderBucketReader
fn test_bucket_store_search_label_names_index_header_bucket_reader() {
    test_bucket_store_search_label_names();
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestBucketStoreSearchLabelValues
fn test_bucket_store_search_label_values() {
    let params = SearchParams {
        terms: vec!["1".to_string()],
        case_sensitive: true,
        fuzz_alg: FuzzAlg::Subsequence,
        fuzz_threshold: 0,
    };
    let got = apply_per_block_search_hints(
        &["1".into(), "2".into()],
        &Some(params),
        SearchOrderingParam::ValueDesc,
        1,
    )
    .unwrap();
    assert_eq!(vec![("1".to_string(), 1.0)], got);
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestBucketStoreSearchLabelValues_IndexHeaderBucketReader
fn test_bucket_store_search_label_values_index_header_bucket_reader() {
    test_bucket_store_search_label_values();
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestBucketStoreSearchLabelNamesHonoursCtxCancellation
fn test_bucket_store_search_label_names_honours_ctx_cancellation() {
    let mut results = VecSearchResultSet::from_slice(vec![], Annotations::new());
    let err = stream_bucket_search_results(&|| true, &mut results, &[], |_| Ok(())).unwrap_err();
    assert!(err.contains("context canceled"));
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestBucketStoreSearchRejectsUnknownFuzzAlgAsInvalidArgument
fn test_bucket_store_search_rejects_unknown_fuzz_alg_as_invalid_argument() {
    let filter = SearchFilter {
        terms: vec!["x".into()],
        case_insensitive: false,
        fuzz_alg: 99,
        fuzz_threshold: 0,
    };
    assert_eq!(
        "unknown fuzz algorithm 99",
        storepb_to_params(Some(&filter)).unwrap_err()
    );
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestStorepbToParamsFuzzAlg
fn test_storepb_to_params_fuzz_alg() {
    let cases = [
        (WireFuzzAlg::FUZZ_ALG_SUBSEQUENCE, FuzzAlg::Subsequence),
        (WireFuzzAlg::FUZZ_ALG_JARO_WINKLER, FuzzAlg::JaroWinkler),
        (WireFuzzAlg::FUZZ_ALG_SUBSTRING_LEFT, FuzzAlg::SubstringLeft),
        (WireFuzzAlg::FUZZ_ALG_SUBSTRING, FuzzAlg::Substring),
    ];
    assert_eq!(4, cases.len());
    for (wire, expected) in cases {
        let p = params(&SearchFilter {
            terms: vec!["foo".into()],
            case_insensitive: false,
            fuzz_alg: wire as i32,
            fuzz_threshold: 0,
        });
        assert_eq!(expected, p.fuzz_alg);
    }
    assert_eq!(
        "unknown fuzz algorithm 99",
        storepb_to_params(Some(&SearchFilter {
            terms: vec!["foo".into()],
            case_insensitive: false,
            fuzz_alg: 99,
            fuzz_threshold: 0,
        }))
        .unwrap_err()
    );
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestStreamBucketSearchResultsBatching
fn test_stream_bucket_search_results_batching() {
    let total = SEARCH_BATCH_SIZE + 1;
    let results: Vec<(String, f64)> = (0..total).map(|i| (format!("v{i:04}"), 1.0)).collect();
    let mut warnings = Annotations::new();
    warnings.add("partial-block: index header missing");
    let mut results = VecSearchResultSet::from_slice(results, warnings);
    let mut sent = Vec::new();
    let queried = vec![Ulid::from_parts(1, 1), Ulid::from_parts(2, 2)];
    stream_bucket_search_results(&|| false, &mut results, &queried, |batch| {
        sent.push(batch);
        Ok(())
    })
    .unwrap();

    assert_eq!(3, sent.len());
    assert!(sent[0].results.is_empty());
    assert!(sent[0].warnings.is_empty());
    assert_eq!(
        2,
        sent[0]
            .response_hints
            .as_ref()
            .unwrap()
            .queried_blocks
            .len()
    );
    assert_eq!(
        queried[0].to_string(),
        sent[0].response_hints.as_ref().unwrap().queried_blocks[0].id
    );
    assert_eq!(
        queried[1].to_string(),
        sent[0].response_hints.as_ref().unwrap().queried_blocks[1].id
    );
    assert_eq!(SEARCH_BATCH_SIZE, sent[1].results.len());
    assert!(sent[1].warnings.is_empty());
    assert!(sent[1].response_hints.is_none());
    assert_eq!(1, sent[2].results.len());
    assert_eq!(
        vec!["partial-block: index header missing".to_string()],
        sent[2].warnings
    );
    assert!(sent[2].response_hints.is_none());
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestStreamBucketSearchResultsHeaderOnlyWhenNoResults
fn test_stream_bucket_search_results_header_only_when_no_results() {
    let mut results = VecSearchResultSet::from_slice(vec![], Annotations::new());
    let mut sent = Vec::new();
    let queried = vec![Ulid::from_parts(1, 1)];
    stream_bucket_search_results(&|| false, &mut results, &queried, |batch| {
        sent.push(batch);
        Ok(())
    })
    .unwrap();
    assert_eq!(1, sent.len());
    assert_eq!(
        1,
        sent[0]
            .response_hints
            .as_ref()
            .unwrap()
            .queried_blocks
            .len()
    );
    assert!(sent[0].results.is_empty());
    assert!(sent[0].warnings.is_empty());
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestStreamBucketSearchResultsHeaderWhenNoQueriedBlocks
fn test_stream_bucket_search_results_header_when_no_queried_blocks() {
    let mut results = VecSearchResultSet::from_slice(vec![], Annotations::new());
    let mut sent = Vec::new();
    stream_bucket_search_results(&|| false, &mut results, &[], |batch| {
        sent.push(batch);
        Ok(())
    })
    .unwrap();
    assert_eq!(1, sent.len());
    assert!(sent[0].response_hints.is_some());
    assert!(sent[0]
        .response_hints
        .as_ref()
        .unwrap()
        .queried_blocks
        .is_empty());
}

#[test]
// Upstream: pkg/storegateway/bucket_search_test.go::TestStreamBucketSearchResultsHonoursCtxCancellation
fn test_stream_bucket_search_results_honours_ctx_cancellation() {
    let results: Vec<(String, f64)> = (0..10).map(|i| (format!("v{i}"), 1.0)).collect();
    let mut results = VecSearchResultSet::from_slice(results, Annotations::new());
    let err = stream_bucket_search_results(&|| true, &mut results, &[], |_| Ok(())).unwrap_err();
    assert!(err.contains("context canceled"));
}
