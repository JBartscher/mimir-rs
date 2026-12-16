#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_queryable_test.go

use std::collections::BTreeMap;

use mimir_querier::distributor_queryable::MetricMetadata;
use mimir_querier::tenantfederation::{
    metadata_tenant_jobs, MetricMetadataMap, TenantContext, DEFAULT_TENANT_LABEL,
};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

fn eq(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::Equal, name, value).unwrap()
}

fn neq(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::NotEqual, name, value).unwrap()
}

fn metadata(metric_type: &str, help: &str) -> MetricMetadata {
    MetricMetadata {
        metric_type: metric_type.to_string(),
        help: help.to_string(),
        unit: String::new(),
    }
}

struct MetadataFixture {
    metadata_by_tenant: BTreeMap<String, MetricMetadataMap>,
}

impl MetadataFixture {
    fn new(entries: &[(&str, &[(&str, MetricMetadata)])]) -> Self {
        Self {
            metadata_by_tenant: entries
                .iter()
                .map(|(tenant, metadata)| {
                    (
                        (*tenant).to_string(),
                        metadata
                            .iter()
                            .map(|(name, metadata)| ((*name).to_string(), metadata.clone()))
                            .collect(),
                    )
                })
                .collect(),
        }
    }

    fn fetch(
        &self,
        ctx: &TenantContext,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<MetricMetadataMap, String> {
        let org_id = ctx.org_id().ok_or("no org id")?;
        let mut ids: Vec<String> = org_id.split('|').map(str::to_string).collect();
        ids.sort();
        ids.dedup();
        let mut jobs = metadata_tenant_jobs(DEFAULT_TENANT_LABEL, &ids, matcher_sets);
        jobs.sort();
        if jobs.len() == 1 {
            return Ok(self.fetch_tenant(&jobs[0], names));
        }
        let mut out = MetricMetadataMap::new();
        for tenant in jobs {
            for (name, metadata) in self.fetch_tenant(&tenant, names) {
                out.entry(name).or_insert(metadata);
            }
        }
        Ok(out)
    }

    fn fetch_tenant(&self, tenant: &str, names: &[String]) -> MetricMetadataMap {
        let tenant_metadata = self.metadata_by_tenant.get(tenant);
        names
            .iter()
            .filter_map(|name| {
                tenant_metadata
                    .and_then(|metadata| metadata.get(name))
                    .map(|metadata| (name.clone(), metadata.clone()))
            })
            .collect()
    }
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_FetchMetricMetadata
#[test]
fn test_merge_queryable_fetch_metric_metadata() {
    let t1_shared = metadata("counter", "from t1");
    let t2_shared = metadata("gauge", "from t2");
    let t2_only = metadata("gauge", "t2 only");
    let fixture = MetadataFixture::new(&[
        ("t1", &[("shared", t1_shared.clone())]),
        ("t2", &[("shared", t2_shared), ("only_t2", t2_only.clone())]),
    ]);

    let got = fixture
        .fetch(
            &TenantContext::new("t1|t2"),
            &["shared".to_string(), "only_t2".to_string()],
            &[],
        )
        .unwrap();
    assert_eq!(got.get("shared"), Some(&t1_shared));
    assert_eq!(got.get("only_t2"), Some(&t2_only));

    let only = metadata("counter", "h");
    let fixture = MetadataFixture::new(&[("only", &[("a", only.clone())])]);
    let got = fixture
        .fetch(
            &TenantContext::new("only"),
            &["a".to_string(), "missing".to_string()],
            &[],
        )
        .unwrap();
    assert_eq!(got, BTreeMap::from([("a".to_string(), only)]));
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_FetchMetricMetadata_HonorsTenantScope
#[test]
fn test_merge_queryable_fetch_metric_metadata_honors_tenant_scope() {
    let t1_metadata = metadata("counter", "from t1");
    let t2_metadata = metadata("gauge", "from t2");
    let t3_metadata = metadata("gauge", "from t3");
    let fixture = MetadataFixture::new(&[
        ("t1", &[("shared", t1_metadata.clone())]),
        ("t2", &[("shared", t2_metadata.clone())]),
        ("t3", &[("shared", t3_metadata.clone())]),
        ("t4", &[("only_t4", metadata("gauge", "t4 only"))]),
    ]);
    let ctx = TenantContext::new("t1|t2|t3|t4");
    let names = ["shared".to_string()];

    let cases: Vec<(&str, Vec<Vec<LabelMatcher>>, Option<MetricMetadata>)> = vec![
        (
            "no tenant selector - first ordered tenant record is used",
            Vec::new(),
            Some(t1_metadata.clone()),
        ),
        (
            "t1 tenant selector",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t1")]],
            Some(t1_metadata),
        ),
        (
            "t2 tenant selector",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t2")]],
            Some(t2_metadata.clone()),
        ),
        (
            "t3 tenant selector",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t3")]],
            Some(t3_metadata.clone()),
        ),
        (
            "t4 tenant selector - tenant lacks the metric",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t4")]],
            None,
        ),
        (
            "unknown tenant selector - no tenant metadata",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t9")]],
            None,
        ),
        (
            "exclude t1 tenant selector",
            vec![vec![neq(DEFAULT_TENANT_LABEL, "t1")]],
            Some(t2_metadata),
        ),
        (
            "exclude t1 and t2 in one selector",
            vec![vec![
                neq(DEFAULT_TENANT_LABEL, "t1"),
                neq(DEFAULT_TENANT_LABEL, "t2"),
            ]],
            Some(t3_metadata.clone()),
        ),
        (
            "union of tenant selectors falls through to the covering tenant",
            vec![
                vec![eq(DEFAULT_TENANT_LABEL, "t4")],
                vec![eq(DEFAULT_TENANT_LABEL, "t3")],
            ],
            Some(t3_metadata),
        ),
    ];

    for (name, matcher_sets, expected) in cases {
        let got = fixture.fetch(&ctx, &names, &matcher_sets).unwrap();
        assert_eq!(got.get("shared"), expected.as_ref(), "{name}");
    }
}
