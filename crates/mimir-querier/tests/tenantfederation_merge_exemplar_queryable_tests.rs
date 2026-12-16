#![allow(warnings)]

//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_exemplar_queryable_test.go

use std::collections::{BTreeMap, BTreeSet};

use mimir_querier::labelaccess::{Exemplar, QueryResult};
use mimir_querier::tenantfederation::{
    filter_tenants_and_rewrite_matchers, ExemplarQuerier, MergeExemplarQuerier,
    MergeExemplarQuerierResult, MergeExemplarQueryable, TenantContext, DEFAULT_TENANT_LABEL,
};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

fn eq(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::Equal, name, value).unwrap()
}

fn regex(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::RegexMatch, name, value).unwrap()
}

fn exemplar(value: f64, timestamp_ms: i64, labels: Labels) -> Exemplar {
    Exemplar {
        labels,
        value,
        timestamp_ms,
    }
}

fn query_result(series_labels: Labels, exemplars: Vec<Exemplar>) -> QueryResult {
    QueryResult {
        series_labels,
        exemplars,
    }
}

fn matcher_tuples(matchers: &[LabelMatcher]) -> Vec<(&str, MatchType, &str)> {
    matchers
        .iter()
        .map(|matcher| {
            (
                matcher.name.as_str(),
                matcher.match_type,
                matcher.value.as_str(),
            )
        })
        .collect()
}

struct MockExemplarQuerier {
    results: Vec<QueryResult>,
    err: Option<String>,
}

impl MockExemplarQuerier {
    fn new(results: Vec<QueryResult>) -> Self {
        Self { results, err: None }
    }
}

impl ExemplarQuerier for MockExemplarQuerier {
    fn select(
        &self,
        _start_ms: i64,
        _end_ms: i64,
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<Vec<QueryResult>, String> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        let mut unique = BTreeMap::new();
        for result in &self.results {
            for matchers in matcher_sets {
                if matcher_sets_match(&result.series_labels, matchers) {
                    unique.insert(result.series_labels.to_string(), result.clone());
                    break;
                }
            }
        }
        Ok(unique.into_values().collect())
    }
}

fn matcher_sets_match(labels: &Labels, matchers: &[LabelMatcher]) -> bool {
    labels.iter().all(|(name, value)| {
        matchers
            .iter()
            .filter(|matcher| matcher.name == name)
            .all(|matcher| matcher.matches(value))
    })
}

fn fixture_results() -> (Vec<QueryResult>, Vec<QueryResult>) {
    let now = 1_700_000_000_000;
    let series_labels = Labels::from_pairs([("__name__", "request_duration_seconds")]);
    (
        vec![query_result(
            series_labels.clone(),
            vec![exemplar(
                123.4,
                now,
                Labels::from_pairs([("traceID", "abc123")]),
            )],
        )],
        vec![query_result(
            series_labels,
            vec![exemplar(
                456.7,
                now,
                Labels::from_pairs([("traceID", "abc456")]),
            )],
        )],
    )
}

fn merge_querier(
    tenants: &[&str],
    queriers: Vec<MockExemplarQuerier>,
) -> MergeExemplarQuerier<MockExemplarQuerier> {
    MergeExemplarQuerier {
        tenants: tenants.iter().map(|tenant| (*tenant).to_string()).collect(),
        queriers,
        id_label_name: DEFAULT_TENANT_LABEL.to_string(),
        max_concurrency: 0,
    }
}

struct MockExemplarQueryable {
    queriers: BTreeMap<String, MockExemplarQuerier>,
    err: Option<String>,
}

impl MockExemplarQueryable {
    fn new(tenant_ids: &[&str]) -> Self {
        Self {
            queriers: tenant_ids
                .iter()
                .map(|tenant| ((*tenant).to_string(), MockExemplarQuerier::new(Vec::new())))
                .collect(),
            err: None,
        }
    }
}

impl mimir_querier::tenantfederation::ExemplarQueryable<MockExemplarQuerier>
    for MockExemplarQueryable
{
    fn exemplar_querier(&self, ctx: &TenantContext) -> Result<MockExemplarQuerier, String> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        let org_id = ctx.org_id().ok_or("no org id")?;
        if org_id.contains('|') {
            return Err(format!("single tenant ID expected, got {org_id}"));
        }
        self.queriers
            .get(org_id)
            .map(|querier| MockExemplarQuerier {
                results: querier.results.clone(),
                err: querier.err.clone(),
            })
            .ok_or_else(|| format!("no mock querier for {org_id}"))
    }
}

// Upstream: pkg/querier/tenantfederation/merge_exemplar_queryable_test.go::TestMergeExemplarQueryable_ExemplarQuerier
#[test]
fn test_merge_exemplar_queryable_exemplar_querier() {
    let queryable = MergeExemplarQueryable::new(MockExemplarQueryable::new(&[]), false, 16);
    assert_eq!(
        queryable
            .exemplar_querier(&TenantContext::default())
            .err()
            .unwrap(),
        "no org id"
    );

    let mut upstream = MockExemplarQueryable::new(&[]);
    upstream.err = Some("unable to get querier".into());
    let queryable = MergeExemplarQueryable::new(upstream, false, 16);
    assert!(queryable
        .exemplar_querier(&TenantContext::new("123"))
        .is_err());

    let queryable = MergeExemplarQueryable::new(MockExemplarQueryable::new(&["123"]), true, 16);
    let MergeExemplarQuerierResult::Upstream(querier) = queryable
        .exemplar_querier(&TenantContext::new("123"))
        .unwrap()
    else {
        panic!("expected the single upstream querier to be returned directly");
    };
    assert!(querier.results.is_empty());

    let queryable = MergeExemplarQueryable::new(MockExemplarQueryable::new(&["123"]), false, 16);
    let MergeExemplarQuerierResult::Merged(querier) = queryable
        .exemplar_querier(&TenantContext::new("123"))
        .unwrap()
    else {
        panic!("expected a merged querier");
    };
    assert_eq!(querier.tenants, ["123"]);
    assert_eq!(querier.queriers.len(), 1);

    let queryable =
        MergeExemplarQueryable::new(MockExemplarQueryable::new(&["123", "456"]), false, 16);
    let MergeExemplarQuerierResult::Merged(querier) = queryable
        .exemplar_querier(&TenantContext::new("123|456"))
        .unwrap()
    else {
        panic!("expected a merged querier");
    };
    assert_eq!(querier.tenants, ["123", "456"]);
    assert_eq!(querier.queriers.len(), 2);
}

// Upstream: pkg/querier/tenantfederation/merge_exemplar_queryable_test.go::TestMergeExemplarQuerier_Select
#[test]
fn test_merge_exemplar_querier_select() {
    let now = 1_700_000_000_000;
    let metric = eq("__name__", "request_duration_seconds");

    let (res1, res2) = fixture_results();
    let querier = merge_querier(
        &["123", "456"],
        vec![
            MockExemplarQuerier::new(res1.clone()),
            MockExemplarQuerier::new(res2.clone()),
        ],
    );
    let matchers = vec![vec![metric.clone()]];
    let exemplars = querier.select(0, now, &matchers).unwrap();
    assert_eq!(exemplars.len(), 2);
    assert_eq!(exemplars[0].series_labels.get(DEFAULT_TENANT_LABEL), "123");
    assert_eq!(exemplars[1].series_labels.get(DEFAULT_TENANT_LABEL), "456");

    let (res1, res2) = fixture_results();
    let querier = merge_querier(
        &["123", "456"],
        vec![
            MockExemplarQuerier::new(res1.clone()),
            MockExemplarQuerier::new(res2.clone()),
        ],
    );
    let matchers = vec![vec![metric.clone(), eq(DEFAULT_TENANT_LABEL, "123")]];
    let exemplars = querier.select(0, now, &matchers).unwrap();
    assert_eq!(exemplars.len(), 1);
    assert_eq!(exemplars[0].series_labels.get(DEFAULT_TENANT_LABEL), "123");
    assert_eq!(exemplars[0].exemplars[0].value, 123.4);
    assert_eq!(exemplars[0].exemplars[0].labels.get("traceID"), "abc123");

    let (res1, res2) = fixture_results();
    let querier = merge_querier(
        &["123", "456"],
        vec![
            MockExemplarQuerier::new(res1.clone()),
            MockExemplarQuerier::new(res2.clone()),
        ],
    );
    let matchers = vec![
        vec![metric.clone(), eq(DEFAULT_TENANT_LABEL, "123")],
        vec![metric.clone(), eq(DEFAULT_TENANT_LABEL, "456")],
    ];
    assert_eq!(querier.select(0, now, &matchers).unwrap().len(), 2);

    let (res1, res2) = fixture_results();
    let querier = merge_querier(
        &["123", "456"],
        vec![
            MockExemplarQuerier::new(res1),
            MockExemplarQuerier::new(res2),
        ],
    );
    assert!(querier.select(0, now, &[]).unwrap().is_empty());

    let (res1, _) = fixture_results();
    let querier = merge_querier(&["123"], vec![MockExemplarQuerier::new(res1)]);
    let exemplars = querier.select(0, now, &[vec![metric.clone()]]).unwrap();
    assert_eq!(exemplars.len(), 1);
    assert_eq!(exemplars[0].series_labels.get(DEFAULT_TENANT_LABEL), "123");

    let (res1, _) = fixture_results();
    let mut failing = MockExemplarQuerier::new(Vec::new());
    failing.err = Some("timeout running exemplar query".into());
    let querier = merge_querier(
        &["123", "456"],
        vec![MockExemplarQuerier::new(res1), failing],
    );
    let err = querier.select(0, now, &[vec![metric.clone()]]).unwrap_err();
    assert!(err.contains("unable to run federated exemplar query for 456"));
    assert!(err.contains("timeout running exemplar query"));

    let tenants = vec!["123".to_string(), "456".to_string()];
    let (matched, rewritten) = filter_tenants_and_rewrite_matchers(
        DEFAULT_TENANT_LABEL,
        &tenants,
        &[
            vec![metric.clone(), eq(DEFAULT_TENANT_LABEL, "123")],
            vec![metric, eq(DEFAULT_TENANT_LABEL, "456")],
        ],
    );
    assert_eq!(
        matched,
        BTreeSet::from(["123".to_string(), "456".to_string()])
    );
    assert_eq!(rewritten.len(), 2);
    assert_eq!(
        matcher_tuples(&rewritten[0]),
        [("__name__", MatchType::Equal, "request_duration_seconds")]
    );
    assert_eq!(
        matcher_tuples(&rewritten[1]),
        [("__name__", MatchType::Equal, "request_duration_seconds")]
    );

    let (matched, rewritten) = filter_tenants_and_rewrite_matchers(
        DEFAULT_TENANT_LABEL,
        &tenants,
        &[vec![
            eq("job", "api"),
            regex("original___tenant_id__", "orig.*"),
        ]],
    );
    assert_eq!(
        matched,
        BTreeSet::from(["123".to_string(), "456".to_string()])
    );
    assert_eq!(
        matcher_tuples(&rewritten[0]),
        [
            ("job", MatchType::Equal, "api"),
            (DEFAULT_TENANT_LABEL, MatchType::RegexMatch, "orig.*"),
        ]
    );
}

struct ConcurrencyProbeQuerier {
    running: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    peak: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ExemplarQuerier for ConcurrencyProbeQuerier {
    fn select(
        &self,
        _start_ms: i64,
        _end_ms: i64,
        _matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<QueryResult>, String> {
        use std::sync::atomic::Ordering;
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(100));
        self.running.fetch_sub(1, Ordering::SeqCst);
        Ok(Vec::new())
    }
}

struct ConcurrencyProbeQueryable {
    running: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    peak: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl mimir_querier::tenantfederation::ExemplarQueryable<ConcurrencyProbeQuerier>
    for ConcurrencyProbeQueryable
{
    fn exemplar_querier(&self, _ctx: &TenantContext) -> Result<ConcurrencyProbeQuerier, String> {
        Ok(ConcurrencyProbeQuerier {
            running: self.running.clone(),
            peak: self.peak.clone(),
        })
    }
}

fn probe_peak(max_concurrency: usize) -> usize {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let running = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let queryable = MergeExemplarQueryable::new(
        ConcurrencyProbeQueryable {
            running: running.clone(),
            peak: peak.clone(),
        },
        false,
        max_concurrency,
    );
    let MergeExemplarQuerierResult::Merged(querier) = queryable
        .exemplar_querier(&TenantContext::new("t1|t2|t3|t4"))
        .unwrap()
    else {
        panic!("expected merged querier");
    };
    querier.select(0, 10, &[]).unwrap();
    peak.load(Ordering::SeqCst)
}

#[test]
fn merge_exemplar_queryable_runs_tenant_selects_concurrently() {
    assert!(
        probe_peak(0) > 1,
        "max_concurrent=0 must not run tenants serially"
    );
    assert!(
        probe_peak(2) > 1,
        "max_concurrent=2 must run tenants in parallel"
    );
    assert_eq!(probe_peak(1), 1, "max_concurrent=1 must serialize tenants");
}
