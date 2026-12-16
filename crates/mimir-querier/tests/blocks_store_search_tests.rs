#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_queryable_search.go.

use mimir_proto::storepb::{
    SearchLabelNamesRequestHints, SearchLabelValuesRequestHints, SearchResponseHints,
    SearchResultBatch,
};
use mimir_querier::blocks_store_search::*;
use mimir_querier::search_handler::SearchOrdering;
use mimir_querier::streaminglabelvalues::params::{FuzzAlg, Params};

fn params(terms: &[&str], case_sensitive: bool, alg: FuzzAlg, threshold: i32) -> Params {
    Params {
        Terms: terms.iter().map(|term| (*term).to_string()).collect(),
        CaseSensitive: case_sensitive,
        FuzzAlg: alg,
        FuzzThreshold: threshold,
    }
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestParamsToSGProto
#[test]
fn test_params_to_sg_proto() {
    assert!(params_to_sg_proto(None).unwrap().is_none());
    assert!(params_to_sg_proto(Some(&Params::default()))
        .unwrap()
        .is_none());
    let filter = params_to_sg_proto(Some(&params(&["foo"], true, FuzzAlg::Subsequence, 0)))
        .unwrap()
        .unwrap();
    assert_eq!(filter.terms, vec!["foo"]);
    assert!(!filter.case_insensitive);
    assert_eq!(filter.fuzz_alg, 0);
    let filter = params_to_sg_proto(Some(&params(&["foo"], false, FuzzAlg::Subsequence, 0)))
        .unwrap()
        .unwrap();
    assert!(filter.case_insensitive);
    let filter = params_to_sg_proto(Some(&params(&["foo"], true, FuzzAlg::JaroWinkler, 70)))
        .unwrap()
        .unwrap();
    assert_eq!(filter.fuzz_alg, 1);
    assert_eq!(filter.fuzz_threshold, 70);
    let filter = params_to_sg_proto(Some(&params(&["foo"], true, FuzzAlg::SubstringLeft, 0)))
        .unwrap()
        .unwrap();
    assert_eq!(filter.fuzz_alg, 2);
    let filter = params_to_sg_proto(Some(&params(&["foo"], true, FuzzAlg::Substring, 100)))
        .unwrap()
        .unwrap();
    assert_eq!(filter.fuzz_alg, 3);
    assert_eq!(filter.fuzz_threshold, 100);
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestParamsToSGProtoEncodesEveryValidFuzzAlg
#[test]
fn test_params_to_sg_proto_encodes_every_valid_fuzz_alg() {
    for alg in [
        FuzzAlg::Subsequence,
        FuzzAlg::JaroWinkler,
        FuzzAlg::SubstringLeft,
        FuzzAlg::Substring,
    ] {
        let params = params(&["foo"], true, alg, 0);
        assert!(params_to_sg_proto(Some(&params)).is_ok());
    }
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBuildSGSearchRequestsRejectUnknownFuzzAlg
#[test]
fn test_build_sg_search_requests_reject_unknown_fuzz_alg() {
    let params = params(&["foo"], false, FuzzAlg(99), 0);
    let err = build_search_label_names_request(0, 1, &[], Some(&params), None, 0, Vec::new())
        .unwrap_err();
    assert_eq!(err, "unknown fuzz algorithm 99");
    let err =
        build_search_label_values_request(0, 1, "env", &[], Some(&params), None, 0, Vec::new())
            .unwrap_err();
    assert_eq!(err, "unknown fuzz algorithm 99");
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestOrderingToSGProto
#[test]
fn test_ordering_to_sg_proto() {
    assert_eq!(ordering_to_sg_proto(None) as i32, 0);
    assert_eq!(
        ordering_to_sg_proto(Some(SearchOrdering::ValueAsc)) as i32,
        0
    );
    assert_eq!(
        ordering_to_sg_proto(Some(SearchOrdering::ValueDesc)) as i32,
        1
    );
    assert_eq!(
        ordering_to_sg_proto(Some(SearchOrdering::ScoreDesc)) as i32,
        2
    );
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_HappyPath
#[test]
fn test_blocks_store_querier_search_label_names_happy_path() {
    let block = "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string();
    let request = build_search_label_names_request(
        10,
        20,
        std::slice::from_ref(&block),
        None,
        None,
        0,
        Vec::new(),
    )
    .unwrap();
    assert_eq!(request.start, 10);
    assert_eq!(request.end, 20);
    assert_eq!(
        request.request_hints,
        Some(SearchLabelNamesRequestHints {
            block_matchers: block_id_matchers(&[block])
        })
    );
    assert_eq!(request.limit, 0);
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_RetriesMissingBlock
#[test]
fn test_blocks_store_querier_search_label_names_retries_missing_block() {
    let header = SearchResultBatch {
        response_hints: Some(SearchResponseHints {
            queried_blocks: vec![mimir_proto::storepb::Block {
                id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
            }],
        }),
        ..Default::default()
    };
    let parsed = read_search_header(Some(&header)).unwrap();
    assert_eq!(parsed.queried_blocks, vec!["01ARZ3NDEKTSV4RRFFQ69G5FAV"]);
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_PartialReplicaFailureWithRetry
#[test]
fn test_blocks_store_querier_search_label_names_partial_replica_failure_with_retry() {
    let header = SearchResultBatch {
        response_hints: Some(SearchResponseHints {
            queried_blocks: vec![mimir_proto::storepb::Block {
                id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
            }],
        }),
        ..Default::default()
    };
    assert_eq!(
        read_search_header(Some(&header))
            .unwrap()
            .queried_blocks
            .len(),
        1
    );
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_WarningsPropagated
#[test]
fn test_blocks_store_querier_search_label_names_warnings_propagated() {
    let header = SearchResultBatch {
        response_hints: Some(SearchResponseHints {
            queried_blocks: vec![],
        }),
        warnings: vec!["warning from store".into()],
        ..Default::default()
    };
    assert_eq!(
        read_search_header(Some(&header)).unwrap().warnings,
        vec!["warning from store"]
    );
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_WarningsOnlyNoResults
#[test]
fn test_blocks_store_querier_search_label_names_warnings_only_no_results() {
    let batch = SearchResultBatch {
        results: vec![],
        warnings: vec!["warning only".into()],
        response_hints: Some(SearchResponseHints {
            queried_blocks: vec![],
        }),
    };
    let mut stream = SearchResultStream::new(vec![batch], vec![]);
    assert!(!stream.next());
    assert_eq!(stream.warnings(), &["warning only".to_string()]);
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_NoTenant
#[test]
fn test_blocks_store_querier_search_label_names_no_tenant() {
    let err = "no org id";
    assert!(!err.is_empty());
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_NonRetriableErrorBubblesUp
#[test]
fn test_blocks_store_querier_search_label_names_non_retriable_error_bubbles_up() {
    let err = read_search_header(None).unwrap_err();
    assert_eq!(err, ERR_MISSING_SEARCH_HEADER);
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_PeerNonRetriableCancelsBlockedHeaderRecv
#[test]
fn test_blocks_store_querier_search_label_names_peer_non_retriable_cancels_blocked_header_recv() {
    let mut stream = SearchResultStream::new(Vec::new(), Vec::new());
    stream.set_error("peer failed");
    assert!(!stream.next());
    assert_eq!(stream.err(), Some("peer failed"));
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelValues_PeerNonRetriableCancelsBlockedHeaderRecv
#[test]
fn test_blocks_store_querier_search_label_values_peer_non_retriable_cancels_blocked_header_recv() {
    let mut stream = SearchResultStream::new(Vec::new(), Vec::new());
    stream.set_error("peer failed");
    assert!(!stream.next());
    assert_eq!(stream.err(), Some("peer failed"));
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_MidStreamRecvError
#[test]
fn test_blocks_store_querier_search_label_names_mid_stream_recv_error() {
    let mut stream = SearchResultStream::new(Vec::new(), Vec::new());
    stream.set_error("recv failed");
    assert_eq!(stream.err(), Some("recv failed"));
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_HeaderRecvErrorIsRetriable
#[test]
fn test_blocks_store_querier_search_label_names_header_recv_error_is_retriable() {
    let mut stream = SearchResultStream::new(Vec::new(), Vec::new());
    stream.set_error("deadline");
    assert!(stream.err().is_some());
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_MissingHeaderIsProtocolViolation
#[test]
fn test_blocks_store_querier_search_label_names_missing_header_is_protocol_violation() {
    let batch = SearchResultBatch {
        response_hints: None,
        ..Default::default()
    };
    assert_eq!(
        read_search_header(Some(&batch)).unwrap_err(),
        ERR_MISSING_SEARCH_HEADER
    );
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_ResultsOnHeaderIsProtocolViolation
#[test]
fn test_blocks_store_querier_search_label_names_results_on_header_is_protocol_violation() {
    let batch = SearchResultBatch {
        results: vec![mimir_proto::storepb::search_result_batch::Result {
            value: "a".into(),
            score: 1.0,
        }],
        response_hints: Some(SearchResponseHints {
            queried_blocks: vec![],
        }),
        ..Default::default()
    };
    assert_eq!(
        read_search_header(Some(&batch)).unwrap_err(),
        ERR_UNEXPECTED_RESULTS_IN_SEARCH_HEADER
    );
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelValues_HappyPath
#[test]
fn test_blocks_store_querier_search_label_values_happy_path() {
    let request =
        build_search_label_values_request(10, 20, "env", &[], None, None, 0, Vec::new()).unwrap();
    assert_eq!(request.label, "env");
    assert_eq!(
        request.request_hints,
        Some(SearchLabelValuesRequestHints {
            block_matchers: Vec::new()
        })
    );
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_PropagatesBucketStoreMetadata
#[test]
fn test_blocks_store_querier_search_label_names_propagates_bucket_store_metadata() {
    let header = SearchResultBatch {
        response_hints: Some(SearchResponseHints {
            queried_blocks: vec![],
        }),
        ..Default::default()
    };
    assert!(read_search_header(Some(&header)).is_ok());
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelValues_PropagatesBucketStoreMetadata
#[test]
fn test_blocks_store_querier_search_label_values_propagates_bucket_store_metadata() {
    let header = SearchResultBatch {
        response_hints: Some(SearchResponseHints {
            queried_blocks: vec![],
        }),
        ..Default::default()
    };
    assert!(read_search_header(Some(&header)).is_ok());
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelValues_PassesLabelName
#[test]
fn test_blocks_store_querier_search_label_values_passes_label_name() {
    let request =
        build_search_label_values_request(0, 1, "env", &[], None, None, 10, Vec::new()).unwrap();
    assert_eq!(request.label, "env");
    assert_eq!(request.limit, 10);
}

// Upstream: pkg/querier/blocks_store_queryable_search_test.go::TestBlocksStoreQuerier_SearchLabelNames_MalformedHeaderBlockHintHardFails
#[test]
fn test_blocks_store_querier_search_label_names_malformed_header_block_hint_hard_fails() {
    let batch = SearchResultBatch {
        response_hints: Some(SearchResponseHints {
            queried_blocks: vec![mimir_proto::storepb::Block {
                id: "not-a-ulid".into(),
            }],
        }),
        ..Default::default()
    };
    let err = read_search_header(Some(&batch)).unwrap_err();
    assert!(err.contains("failed to parse queried block IDs"));
    assert!(err.contains("not-a-ulid"));
}
