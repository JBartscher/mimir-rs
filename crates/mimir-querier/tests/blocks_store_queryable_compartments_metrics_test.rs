#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_queryable_compartments_test.go.

use std::collections::{BTreeSet, HashMap};

use mimir_querier::blocks_finder_bucket_index::{
    BucketIndexBlocksFinder, BucketIndexBlocksFinderConfig,
};
use mimir_storage::bucket::BucketClient;
use mimir_storage::tsdb_blocks::bucketcache::{new_mock_cache, CachingBucket, CachingBucketConfig};
use mimir_storage::tsdb_blocks::caching_config::{configure_metadata_caching, MetadataCacheConfig};
use prometheus::core::{Collector, Desc};
use prometheus::proto::{LabelPair, MetricFamily};
use prometheus::Registry;

struct ScopedCollector {
    child: Registry,
    labels: Vec<(String, String)>,
}

impl Collector for ScopedCollector {
    fn desc(&self) -> Vec<&Desc> {
        // Descs are leaked intentionally; the collector lives for the test.
        let mut out = Vec::new();
        for family in self.child.gather() {
            let existing: Vec<String> = family
                .get_metric()
                .first()
                .map(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .map(|label| label.get_name().to_string())
                        .collect()
                })
                .unwrap_or_default();
            let const_labels: HashMap<String, String> = self.labels.iter().cloned().collect();
            let variable: Vec<String> = existing
                .into_iter()
                .filter(|name| !const_labels.contains_key(name))
                .collect();
            if let Ok(desc) = Desc::new(
                family.get_name().to_string(),
                family.get_help().to_string(),
                variable,
                const_labels,
            ) {
                out.push(&*Box::leak(Box::new(desc)));
            }
        }
        out
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut families = self.child.gather();
        for family in &mut families {
            for metric in family.mut_metric() {
                let existing: Vec<String> = metric
                    .get_label()
                    .iter()
                    .map(|label| label.get_name().to_string())
                    .collect();
                for (name, value) in &self.labels {
                    if existing.iter().any(|existing| existing == name) {
                        continue;
                    }
                    let mut pair = LabelPair::default();
                    pair.set_name(name.clone());
                    pair.set_value(value.clone());
                    metric.mut_label().push(pair);
                }
                metric
                    .mut_label()
                    .sort_by(|a, b| a.get_name().cmp(b.get_name()));
            }
        }
        families
    }
}

fn bucket_name(idx: usize) -> String {
    format!("blocks-rc-{idx}")
}

fn register_finder_metrics(parent: &Registry, idx: usize) {
    let bucket_name = bucket_name(idx);
    let child = Registry::new();

    let bucket = BucketClient::new_in_memory(bucket_name.clone())
        .with_metrics(&child, "querier")
        .expect("bucket metrics");

    let metadata_cache = new_mock_cache();
    let mut caching_cfg = CachingBucketConfig::new();
    configure_metadata_caching(
        &metadata_cache,
        &MetadataCacheConfig::default(),
        &mut caching_cfg,
    );
    let _ = CachingBucket::new(
        "blocks",
        &bucket_name,
        BucketClient::new_in_memory(bucket_name.clone()),
        caching_cfg,
        &child,
    )
    .expect("caching bucket");

    let _ = BucketIndexBlocksFinder::new(
        BucketIndexBlocksFinderConfig::default(),
        bucket,
        None,
        Some(&child),
    )
    .expect("bucket index finder");

    parent
        .register(Box::new(ScopedCollector {
            child,
            labels: vec![
                ("bucket".to_string(), bucket_name),
                ("component".to_string(), "querier".to_string()),
            ],
        }))
        .expect("register scoped finder metrics");
}

fn metric_count(registry: &Registry, name: &str) -> usize {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .map(|family| family.get_metric().len())
        .unwrap_or(0)
}

fn metric_for_bucket<'a>(
    families: &'a [MetricFamily],
    name: &str,
    bucket: &str,
) -> &'a prometheus::proto::Metric {
    let family = families
        .iter()
        .find(|family| family.get_name() == name)
        .unwrap_or_else(|| panic!("missing metric family {name}"));
    family
        .get_metric()
        .iter()
        .find(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.get_name() == "bucket" && label.get_value() == bucket)
        })
        .unwrap_or_else(|| panic!("missing {name} for bucket {bucket}"))
}

// Upstream: pkg/querier/blocks_store_queryable_compartments_test.go::TestNewBlocksStoreQueryableFinder_MetricsAreScopedToReadCompartment
#[test]
fn test_new_blocks_store_queryable_finder_metrics_are_scoped_to_read_compartment() {
    const NUM_COMPARTMENTS: usize = 3;

    let registry = Registry::new();
    for idx in 0..NUM_COMPARTMENTS {
        register_finder_metrics(&registry, idx);
    }

    let families = registry.gather();
    assert!(
        !families.is_empty(),
        "the finder should register at least one metric"
    );

    for family in &families {
        let mut scopes = BTreeSet::new();
        for metric in family.get_metric() {
            let labels: HashMap<&str, &str> = metric
                .get_label()
                .iter()
                .map(|label| (label.get_name(), label.get_value()))
                .collect();
            assert_eq!(
                labels.get("component"),
                Some(&"querier"),
                "metric {} is not reported by the plain component",
                family.get_name()
            );
            if let Some(bucket) = labels.get("bucket") {
                scopes.insert((*bucket).to_string());
            }
        }
        assert_eq!(
            scopes.len(),
            NUM_COMPARTMENTS,
            "metric {} is not scoped to one read compartment per series: {scopes:?}",
            family.get_name()
        );
        for idx in 0..NUM_COMPARTMENTS {
            assert!(scopes.contains(&bucket_name(idx)), "{}", family.get_name());
        }
    }

    for name in [
        "thanos_objstore_bucket_last_successful_upload_time",
        "thanos_store_bucket_cache_operation_requests_total",
        "cortex_bucket_index_loads_total",
    ] {
        assert!(
            metric_count(&registry, name) > 0,
            "metric {name} is not registered"
        );
    }

    for idx in 0..NUM_COMPARTMENTS {
        let bucket = bucket_name(idx);
        let upload = metric_for_bucket(
            &families,
            "thanos_objstore_bucket_last_successful_upload_time",
            &bucket,
        );
        assert_eq!(upload.get_gauge().get_value(), 0.0, "{bucket}");
        let loads = metric_for_bucket(&families, "cortex_bucket_index_loads_total", &bucket);
        assert_eq!(loads.get_counter().get_value(), 0.0, "{bucket}");
    }

    // Also exercise the helper used by the upstream test's shared metadata cache
    // registration exception: the same cache may be registered once and reused.
    let cache = new_mock_cache();
}
