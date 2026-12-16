#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_metadata_test.go

use mimir_querier::distributor_queryable::ScrapeMetadata;
use mimir_querier::tenantfederation::{merge_metadata_suppliers, MetadataSupplier};

struct MockMetadataSupplier {
    results: std::collections::BTreeMap<String, Vec<ScrapeMetadata>>,
}

impl MetadataSupplier for MockMetadataSupplier {
    fn metrics_metadata(&self, tenant_id: &str) -> Result<Vec<ScrapeMetadata>, String> {
        self.results
            .get(tenant_id)
            .cloned()
            .ok_or_else(|| format!("no mock results for tenant ID {tenant_id} available"))
    }
}

fn fixture_metadata_1() -> ScrapeMetadata {
    ScrapeMetadata {
        metric_family: "up".into(),
        metric_type: "gauge".into(),
        help: String::new(),
        unit: String::new(),
    }
}

fn fixture_metadata_2() -> ScrapeMetadata {
    ScrapeMetadata {
        metric_family: "requests".into(),
        metric_type: "counter".into(),
        help: String::new(),
        unit: String::new(),
    }
}

fn supplier(results: &[(&str, Vec<ScrapeMetadata>)]) -> MockMetadataSupplier {
    MockMetadataSupplier {
        results: results
            .iter()
            .map(|(tenant, metadata)| ((*tenant).to_string(), metadata.clone()))
            .collect(),
    }
}

// Upstream: pkg/querier/tenantfederation/merge_metadata_test.go::TestMergeMetadataSupplier_MetricsMetadata
#[test]
fn test_merge_metadata_supplier_metrics_metadata() {
    let metadata1 = fixture_metadata_1();
    let metadata2 = fixture_metadata_2();

    let upstream = supplier(&[]);
    let err = merge_metadata_suppliers(&upstream, &[]).unwrap_err();
    assert_eq!(err, "no org id");

    let upstream = supplier(&[("team-a", vec![metadata1.clone()])]);
    let res = merge_metadata_suppliers(&upstream, &["team-a".into()]).unwrap();
    assert_eq!(res.len(), 1);
    assert!(res.contains(&metadata1));

    let upstream = supplier(&[
        ("team-a", vec![metadata1.clone()]),
        ("team-b", vec![metadata2.clone()]),
    ]);
    let res = merge_metadata_suppliers(&upstream, &["team-a".into(), "team-b".into()]).unwrap();
    assert_eq!(res.len(), 2);
    assert!(res.contains(&metadata1));
    assert!(res.contains(&metadata2));

    let upstream = supplier(&[
        ("team-a", vec![metadata1.clone()]),
        ("team-b", vec![metadata1.clone(), metadata2.clone()]),
    ]);
    let res = merge_metadata_suppliers(&upstream, &["team-a".into(), "team-b".into()]).unwrap();
    assert_eq!(res.len(), 2);
    assert!(res.contains(&metadata1));
    assert!(res.contains(&metadata2));
}
