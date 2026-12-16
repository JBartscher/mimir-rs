#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/metadata_handler.go.

use mimir_querier::metadata_handler::{
    metadata_handler, MetadataResponse, MetadataSupplier, MetricMetadata,
};

struct MockDistributor {
    metadata: Vec<MetricMetadata>,
    err: Option<String>,
}

impl MetadataSupplier for MockDistributor {
    fn metrics_metadata(
        &self,
        _limit: i32,
        _limit_per_metric: i32,
        _metric: &str,
    ) -> Result<Vec<MetricMetadata>, String> {
        match &self.err {
            Some(err) => Err(err.clone()),
            None => Ok(self.metadata.clone()),
        }
    }
}

fn full_metadata() -> Vec<MetricMetadata> {
    vec![
        MetricMetadata {
            metric_family: "alertmanager_dispatcher_aggregation_groups".into(),
            metadata_type: "gauge".into(),
            help: "Number of active aggregation groups".into(),
            unit: String::new(),
        },
        MetricMetadata {
            metric_family: "go_gc_duration_seconds".into(),
            metadata_type: "summary".into(),
            help: "A summary of the pause duration of garbage collection cycles".into(),
            unit: String::new(),
        },
        MetricMetadata {
            metric_family: "go_gc_duration_seconds".into(),
            metadata_type: "summary".into(),
            help: "A summary of the pause duration of garbage collection cycles 2".into(),
            unit: String::new(),
        },
    ]
}

fn successful_data(response: MetadataResponse) -> serde_json::Value {
    match response {
        MetadataResponse::Success(success) => {
            assert_eq!(success.status, "success");
            serde_json::to_value(success.data).unwrap()
        }
        MetadataResponse::Error(err) => panic!("unexpected error: {}", err.error),
    }
}

// Upstream: pkg/querier/metadata_handler_test.go::TestMetadataHandler_Success
#[test]
fn test_metadata_handler_success() {
    let supplier = MockDistributor {
        metadata: full_metadata(),
        err: None,
    };
    let full = successful_data(metadata_handler(&supplier, ""));
    assert_eq!(full.as_object().map(|m| m.len()), Some(2));
    assert_eq!(
        full["go_gc_duration_seconds"].as_array().map(Vec::len),
        Some(2)
    );

    for query in ["limit=-1", "limit_per_metric=-1", "limit_per_metric=0"] {
        assert_eq!(successful_data(metadata_handler(&supplier, query)), full);
    }
    let empty = successful_data(metadata_handler(&supplier, "limit=0"));
    assert_eq!(empty.as_object().map(|m| m.len()), Some(0));
    let one = successful_data(metadata_handler(&supplier, "limit=1"));
    assert_eq!(one.as_object().map(|m| m.len()), Some(1));
    assert!(one
        .get("alertmanager_dispatcher_aggregation_groups")
        .is_some());
    let one_per = successful_data(metadata_handler(&supplier, "limit_per_metric=1"));
    assert_eq!(
        one_per["go_gc_duration_seconds"].as_array().map(Vec::len),
        Some(1)
    );
}

// Upstream: pkg/querier/metadata_handler_test.go::TestMetadataHandler_Empty
#[test]
fn test_metadata_handler_empty() {
    let supplier = MockDistributor {
        metadata: vec![],
        err: None,
    };
    assert_eq!(
        successful_data(metadata_handler(&supplier, "")),
        serde_json::json!({})
    );
}

// Upstream: pkg/querier/metadata_handler_test.go::TestMetadataHandler_Error
#[test]
fn test_metadata_handler_error() {
    let supplier = MockDistributor {
        metadata: vec![],
        err: Some("no user id".into()),
    };
    let response = metadata_handler(&supplier, "");
    assert_eq!(response.status_code(), 400);
    match response {
        MetadataResponse::Error(err) => {
            assert_eq!(err.status, "error");
            assert_eq!(err.error, "no user id");
        }
        MetadataResponse::Success(_) => panic!("expected error"),
    }
}
