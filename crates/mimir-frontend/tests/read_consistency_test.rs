#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/read_consistency_test.go.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use mimir_frontend::querymiddleware::codec::{
    READ_CONSISTENCY_EVENTUAL, READ_CONSISTENCY_OFFSETS_HEADER, READ_CONSISTENCY_STRONG,
};
use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::read_consistency::{
    encode_offsets_v2, get_default_read_consistency, new_read_consistency_metrics,
    read_consistency_metrics_topic_label, EncodedOffsets, MultiClusterReadConsistencyOffsetsReader,
    ReadConsistencyOffsetsReader, ReadConsistencyRoundTripper,
    SingleClusterReadConsistencyOffsetsReader,
};
use mimir_frontend::querymiddleware::roundtrip::{MiddlewareError, RoundTripper};
use mimir_storage::ingest::{PartitionOffsets, PartitionsOffsets};
use prometheus::Encoder;

fn downstream(captured: Arc<Mutex<Option<http::Request<Vec<u8>>>>>) -> Arc<dyn RoundTripper> {
    Arc::new(move |req: &http::Request<Vec<u8>>| {
        *captured.lock().unwrap_or_else(|err| err.into_inner()) = Some(req.clone());
        Ok(http::Response::builder()
            .status(200)
            .body(Vec::new())
            .unwrap_or_else(|_| http::Response::new(Vec::new())))
    }) as Arc<dyn RoundTripper>
}

fn metric_value(registry: &prometheus::Registry, name: &str, labels: &[(&str, &str)]) -> f64 {
    let families = registry.gather();
    let family = families
        .iter()
        .find(|family| family.get_name() == name)
        .unwrap_or_else(|| panic!("metric {name} not found"));
    family
        .get_metric()
        .iter()
        .find(|metric| {
            labels.iter().all(|(key, value)| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == *key && label.get_value() == *value)
            })
        })
        .unwrap_or_else(|| panic!("metric {name} with labels {labels:?} not found"))
        .get_counter()
        .get_value()
}

#[test]
// Upstream: pkg/frontend/querymiddleware/read_consistency_test.go::TestGetDefaultReadConsistency
fn test_get_default_read_consistency() {
    let mut by_tenant = HashMap::new();
    by_tenant.insert(
        "tenant-b".to_string(),
        MockLimits {
            ingest_storage_read_consistency: READ_CONSISTENCY_EVENTUAL.to_string(),
            ..Default::default()
        },
    );
    by_tenant.insert(
        "tenant-c".to_string(),
        MockLimits {
            ingest_storage_read_consistency: READ_CONSISTENCY_STRONG.to_string(),
            ..Default::default()
        },
    );
    let limits = mimir_frontend::querymiddleware::limits::MultiTenantMockLimits { by_tenant };
    for (tenants, expected) in [
        (vec!["tenant-a"], READ_CONSISTENCY_EVENTUAL),
        (vec!["tenant-b"], READ_CONSISTENCY_EVENTUAL),
        (vec!["tenant-c"], READ_CONSISTENCY_STRONG),
        (vec!["tenant-a", "tenant-b"], READ_CONSISTENCY_EVENTUAL),
        (vec!["tenant-a", "tenant-c"], READ_CONSISTENCY_STRONG),
        (vec!["tenant-b", "tenant-c"], READ_CONSISTENCY_STRONG),
    ] {
        let tenants: Vec<String> = tenants.into_iter().map(str::to_string).collect();
        assert_eq!(get_default_read_consistency(&tenants, &limits), expected);
    }
    assert_eq!(
        read_consistency_metrics_topic_label(&["topic-a".to_string()]),
        "topic-a"
    );
    assert_eq!(
        read_consistency_metrics_topic_label(&["topic-a".to_string(), "topic-b".to_string()]),
        "mixed"
    );
}

#[derive(Clone)]
struct StaticOffsetsReader {
    encoded: String,
    topics: Vec<String>,
    fetches: Arc<Mutex<usize>>,
}

impl ReadConsistencyOffsetsReader for StaticOffsetsReader {
    fn wait_next_encoded_offsets(&self) -> Result<String, String> {
        *self.fetches.lock().unwrap_or_else(|err| err.into_inner()) += 1;
        Ok(self.encoded.clone())
    }

    fn topics(&self) -> Vec<String> {
        self.topics.clone()
    }
}

fn run_consistency_case(
    limits: MockLimits,
    requested_consistency: Option<&str>,
    offsets_reader: Arc<dyn ReadConsistencyOffsetsReader>,
    registry: &prometheus::Registry,
) -> (http::Request<Vec<u8>>, String, usize) {
    let captured = Arc::new(Mutex::new(None));
    let metrics = new_read_consistency_metrics(Some(registry), offsets_reader.as_ref());
    let round_tripper = ReadConsistencyRoundTripper::new(
        downstream(captured.clone()),
        offsets_reader,
        Arc::new(limits),
        metrics,
    );
    let mut request = http::Request::builder()
        .method("GET")
        .uri("/")
        .body(Vec::new())
        .unwrap_or_else(|_| http::Request::new(Vec::new()));
    round_tripper
        .round_trip(&mut request, &["user-1".to_string()], requested_consistency)
        .unwrap_or_else(|err| panic!("{err}"));
    let request = captured
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
        .unwrap_or_else(|| panic!("downstream not called"));
    let header = request
        .headers()
        .get(READ_CONSISTENCY_OFFSETS_HEADER)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    (request, header, 0)
}

#[test]
// Upstream: pkg/frontend/querymiddleware/read_consistency_test.go::TestReadConsistencyRoundTripper_SingleCluster
fn test_read_consistency_round_tripper_single_cluster() {
    let cases = [
        (
            "eventual default, no explicit level",
            MockLimits {
                ingest_storage_read_consistency: READ_CONSISTENCY_EVENTUAL.to_string(),
                ..Default::default()
            },
            None,
            false,
        ),
        (
            "strong default, explicit eventual",
            MockLimits {
                ingest_storage_read_consistency: READ_CONSISTENCY_STRONG.to_string(),
                ..Default::default()
            },
            Some(READ_CONSISTENCY_EVENTUAL),
            false,
        ),
        (
            "eventual default, explicit strong",
            MockLimits {
                ingest_storage_read_consistency: READ_CONSISTENCY_EVENTUAL.to_string(),
                ..Default::default()
            },
            Some(READ_CONSISTENCY_STRONG),
            true,
        ),
        (
            "strong default, no explicit level",
            MockLimits {
                ingest_storage_read_consistency: READ_CONSISTENCY_STRONG.to_string(),
                ..Default::default()
            },
            None,
            true,
        ),
    ];
    for (name, limits, requested, expect_offsets) in cases {
        let offsets = HashMap::from([(0, 2), (1, 1), (2, 0)]);
        let fetches = Arc::new(Mutex::new(0));
        let reader: Arc<dyn ReadConsistencyOffsetsReader> =
            Arc::new(SingleClusterReadConsistencyOffsetsReader::new("test", {
                let offsets = offsets.clone();
                let fetches = fetches.clone();
                move || {
                    *fetches.lock().unwrap_or_else(|err| err.into_inner()) += 1;
                    Ok(offsets.clone())
                }
            }));
        let registry = prometheus::Registry::new();
        let (_, header, _) = run_consistency_case(limits, requested, reader, &registry);
        assert_eq!(
            *fetches.lock().unwrap_or_else(|err| err.into_inner()),
            usize::from(expect_offsets),
            "{name}"
        );
        if expect_offsets {
            let parsed = EncodedOffsets(header.clone());
            for (partition, expected) in [(0, 2), (1, 1), (2, 0)] {
                let actual = parsed
                    .lookup(0, partition)
                    .unwrap_or_else(|| panic!("missing partition {partition}"));
                assert_eq!(actual.for_kafka_cluster(0), expected, "{name}");
            }
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_ingest_storage_strong_consistency_requests_total",
                    &[("topic", "test"), ("with_offset", "false")]
                ),
                1.0,
                "{name}"
            );
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_ingest_storage_strong_consistency_requests_total",
                    &[("topic", "test"), ("with_offset", "true")]
                ),
                0.0,
                "{name}"
            );
        } else {
            assert!(header.is_empty(), "{name}: {header}");
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_ingest_storage_strong_consistency_requests_total",
                    &[("topic", "test"), ("with_offset", "false")]
                ),
                0.0,
                "{name}"
            );
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_ingest_storage_strong_consistency_requests_total",
                    &[("topic", "test"), ("with_offset", "true")]
                ),
                0.0,
                "{name}"
            );
        }
        assert_eq!(
            metric_value(
                &registry,
                "cortex_ingest_storage_strong_consistency_failures_total",
                &[("topic", "test")]
            ),
            0.0,
            "{name}"
        );
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/read_consistency_test.go::TestReadConsistencyRoundTripper_MultiCluster
fn test_read_consistency_round_tripper_multi_cluster() {
    let cases = [
        (
            "eventual default, no explicit level",
            MockLimits {
                ingest_storage_read_consistency: READ_CONSISTENCY_EVENTUAL.to_string(),
                ..Default::default()
            },
            None,
            false,
        ),
        (
            "strong default, explicit eventual",
            MockLimits {
                ingest_storage_read_consistency: READ_CONSISTENCY_STRONG.to_string(),
                ..Default::default()
            },
            Some(READ_CONSISTENCY_EVENTUAL),
            false,
        ),
        (
            "eventual default, explicit strong",
            MockLimits {
                ingest_storage_read_consistency: READ_CONSISTENCY_EVENTUAL.to_string(),
                ..Default::default()
            },
            Some(READ_CONSISTENCY_STRONG),
            true,
        ),
        (
            "strong default, no explicit level",
            MockLimits {
                ingest_storage_read_consistency: READ_CONSISTENCY_STRONG.to_string(),
                ..Default::default()
            },
            None,
            true,
        ),
    ];

    let cluster0_topic0 = HashMap::from([(0, 2), (1, 1), (2, 0)]);
    let cluster0_topic1 = HashMap::from([(0, 0)]);
    let cluster1_topic0 = HashMap::from([(0, 0)]);
    let merged = mimir_storage::ingest::merge_topics_partitions_offsets(&[
        HashMap::from([
            ("test-0".to_string(), cluster0_topic0),
            ("test-1".to_string(), cluster0_topic1),
        ]),
        HashMap::from([("test-0".to_string(), cluster1_topic0)]),
    ]);
    let expected_by_topic: HashMap<usize, PartitionsOffsets> = HashMap::from([
        (0, merged.get("test-0").cloned().unwrap_or_default()),
        (1, merged.get("test-1").cloned().unwrap_or_default()),
    ]);
    let encoded = encode_offsets_v2(&expected_by_topic);

    for (name, limits, requested, expect_offsets) in cases {
        let reader: Arc<dyn ReadConsistencyOffsetsReader> =
            Arc::new(MultiClusterReadConsistencyOffsetsReader::new(
                vec!["test-0".to_string(), "test-1".to_string()],
                {
                    let merged = merged.clone();
                    move || Ok(merged.clone())
                },
            ));
        let registry = prometheus::Registry::new();
        let (_, header, _) = run_consistency_case(limits, requested, reader, &registry);
        if expect_offsets {
            assert_eq!(header, encoded, "{name}");
            let parsed = EncodedOffsets(header);
            for (topic, partitions) in &expected_by_topic {
                for (partition, cluster_offsets) in partitions {
                    let actual = parsed
                        .lookup(*topic, *partition)
                        .unwrap_or_else(|| panic!("missing {topic}/{partition}"));
                    assert_eq!(&actual, cluster_offsets, "{name}");
                }
            }
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_ingest_storage_strong_consistency_requests_total",
                    &[("topic", "mixed"), ("with_offset", "false")]
                ),
                1.0,
                "{name}"
            );
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_ingest_storage_strong_consistency_requests_total",
                    &[("topic", "mixed"), ("with_offset", "true")]
                ),
                0.0,
                "{name}"
            );
        } else {
            assert!(header.is_empty(), "{name}: {header}");
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_ingest_storage_strong_consistency_requests_total",
                    &[("topic", "mixed"), ("with_offset", "false")]
                ),
                0.0,
                "{name}"
            );
            assert_eq!(
                metric_value(
                    &registry,
                    "cortex_ingest_storage_strong_consistency_requests_total",
                    &[("topic", "mixed"), ("with_offset", "true")]
                ),
                0.0,
                "{name}"
            );
        }
        assert_eq!(
            metric_value(
                &registry,
                "cortex_ingest_storage_strong_consistency_failures_total",
                &[("topic", "mixed")]
            ),
            0.0,
            "{name}"
        );
    }
}

#[test]
fn test_encoded_offsets_lookup_rejects_other_compartments() {
    let offsets = EncodedOffsets("v1=0:10,1:20".to_string());
    assert!(offsets.lookup(1, 0).is_none());
    assert!(offsets.lookup(0, 2).is_none());
    assert_eq!(
        offsets
            .lookup(0, 1)
            .map(|offsets| offsets.for_kafka_cluster(0)),
        Some(20)
    );
    let v2 = EncodedOffsets("v2=1/0:1;2;3".to_string());
    assert_eq!(
        v2.lookup(1, 0),
        Some(PartitionOffsets::new_multi_cluster(vec![1, 2, 3]))
    );
    assert!(v2.lookup(0, 0).is_none());
}

#[test]
fn test_read_consistency_round_tripper_passes_through_without_tenant() {
    let reader: Arc<dyn ReadConsistencyOffsetsReader> = Arc::new(StaticOffsetsReader {
        encoded: String::new(),
        topics: vec!["test".to_string()],
        fetches: Arc::new(Mutex::new(0)),
    });
    let registry = prometheus::Registry::new();
    let captured = Arc::new(Mutex::new(None));
    let round_tripper = ReadConsistencyRoundTripper::new(
        downstream(captured.clone()),
        reader,
        Arc::new(MockLimits::default()),
        new_read_consistency_metrics(
            Some(&registry),
            &StaticOffsetsReader {
                encoded: String::new(),
                topics: vec!["test".to_string()],
                fetches: Arc::new(Mutex::new(0)),
            },
        ),
    );
    let mut request = http::Request::new(Vec::new());
    let result = round_tripper.round_trip(&mut request, &[], None);
    assert!(matches!(result, Err(MiddlewareError { .. })));
    assert_eq!(
        result
            .err()
            .and_then(|err| err.api_error)
            .map(|err| err.error_type),
        Some(mimir_frontend::querymiddleware::roundtrip::APIErrorType::BadData)
    );
}

#[test]
fn test_metrics_text_format_contains_expected_families() {
    let reader: Arc<dyn ReadConsistencyOffsetsReader> = Arc::new(StaticOffsetsReader {
        encoded: String::new(),
        topics: vec!["topic-a".to_string()],
        fetches: Arc::new(Mutex::new(0)),
    });
    let registry = prometheus::Registry::new();
    let _metrics = new_read_consistency_metrics(Some(&registry), reader.as_ref());
    let mut buffer = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&registry.gather(), &mut buffer)
        .unwrap_or_else(|err| panic!("{err}"));
    let text = String::from_utf8(buffer).unwrap_or_default();
    assert!(text.contains("cortex_ingest_storage_strong_consistency_requests_total"));
    assert!(text.contains("cortex_ingest_storage_strong_consistency_failures_total"));
}
