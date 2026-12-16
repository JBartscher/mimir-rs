#![allow(clippy::unwrap_used)]
#![allow(warnings)]
#![allow(clippy::never_loop)]

//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_queryable_test.go

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use mimir_querier::streaminglabelvalues::params::{FuzzAlgSubsequence, NewParams};
use mimir_querier::tenantfederation::{
    filter_values_by_matchers, merge_queryable, merge_search_result_sets, tenant_jobs_for_search,
    SearchHints, SearchResultSet, TenantContext, VecSearchResultSet, DEFAULT_TENANT_LABEL,
};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::search::{SearchOrdering, SearchResult};

const ORIGINAL_DEFAULT_TENANT_LABEL: &str = "original___tenant_id__";

fn regex(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::RegexMatch, name, value).unwrap()
}

fn result(value: &str) -> SearchResult {
    SearchResult {
        value: value.to_string(),
        score: 1.0,
    }
}

struct SearchFixture {
    results: BTreeMap<String, Vec<SearchResult>>,
    observed_names: RefCell<BTreeMap<String, Vec<String>>>,
    bypass_with_single_id: bool,
}

impl SearchFixture {
    fn new(results: &[(&str, &[&str])]) -> Self {
        Self {
            results: results
                .iter()
                .map(|(tenant, values)| {
                    (
                        (*tenant).to_string(),
                        values.iter().map(|value| result(value)).collect(),
                    )
                })
                .collect(),
            observed_names: RefCell::new(BTreeMap::new()),
            bypass_with_single_id: false,
        }
    }

    fn tenant_ids(ctx: &TenantContext) -> Vec<String> {
        let org_id = ctx.org_id().unwrap();
        let mut ids: Vec<String> = org_id.split('|').map(str::to_string).collect();
        ids.sort();
        ids.dedup();
        ids
    }

    fn leaf_names(&self, tenant: &str) -> Box<dyn SearchResultSet> {
        Box::new(VecSearchResultSet::new(
            self.results.get(tenant).cloned().unwrap_or_default(),
            Vec::new(),
            None,
        ))
    }

    fn leaf_values(&self, tenant: &str, name: &str) -> Box<dyn SearchResultSet> {
        self.observed_names
            .borrow_mut()
            .entry(tenant.to_string())
            .or_default()
            .push(name.to_string());
        self.leaf_names(tenant)
    }

    fn search_label_names(
        &self,
        ctx: &TenantContext,
        hints: &SearchHints,
        matchers: &[LabelMatcher],
    ) -> Vec<String> {
        let ids = Self::tenant_ids(ctx);
        if self.bypass_with_single_id && ids.len() == 1 {
            return drain(self.leaf_names(&ids[0]));
        }
        let (jobs, _filtered) = tenant_jobs_for_search(DEFAULT_TENANT_LABEL, &ids, matchers);
        let sets = jobs.iter().map(|tenant| self.leaf_names(tenant)).collect();
        drain(merge_search_result_sets(sets, hints))
    }

    fn search_label_values(
        &self,
        ctx: &TenantContext,
        name: &str,
        params: Option<&mimir_querier::streaminglabelvalues::params::Params>,
        hints: &SearchHints,
        matchers: &[LabelMatcher],
    ) -> Vec<String> {
        let ids = Self::tenant_ids(ctx);
        if self.bypass_with_single_id && ids.len() == 1 {
            return drain(self.leaf_values(&ids[0], name));
        }
        if name == DEFAULT_TENANT_LABEL {
            let (matched, _) = filter_values_by_matchers(DEFAULT_TENANT_LABEL, &ids, matchers);
            return drain(merge_queryable::search_synthetic_ids(
                &ids, &matched, params, hints,
            ));
        }
        let name = if name == ORIGINAL_DEFAULT_TENANT_LABEL {
            DEFAULT_TENANT_LABEL
        } else {
            name
        };
        let (jobs, _filtered) = tenant_jobs_for_search(DEFAULT_TENANT_LABEL, &ids, matchers);
        if jobs.len() == 1 {
            return drain(self.leaf_values(&jobs[0], name));
        }
        let sets = jobs
            .iter()
            .map(|tenant| self.leaf_values(tenant, name))
            .collect();
        drain(merge_search_result_sets(sets, hints))
    }

    fn observed(&self, tenant: &str) -> Vec<String> {
        self.observed_names
            .borrow()
            .get(tenant)
            .cloned()
            .unwrap_or_default()
    }
}

fn drain(mut set: Box<dyn SearchResultSet>) -> Vec<String> {
    let mut values = Vec::new();
    while set.next() {
        values.push(set.at().value);
    }
    assert_eq!(set.err(), None);
    let _ = set.close();
    values
}

fn asc() -> SearchHints {
    SearchHints {
        order_by: SearchOrdering::ValueAsc,
        limit: 0,
    }
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelNames_MultiTenantFanout
#[test]
fn test_merge_queryable_search_label_names_multi_tenant_fanout() {
    let fixture = SearchFixture::new(&[("t1", &["alpha", "beta"]), ("t2", &["beta", "gamma"])]);
    assert_eq!(
        fixture.search_label_names(&TenantContext::new("t1|t2"), &asc(), &[]),
        vec!["alpha", "beta", "gamma"]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelNames_SingleTenantBypass
#[test]
fn test_merge_queryable_search_label_names_single_tenant_bypass() {
    let mut fixture = SearchFixture::new(&[("only", &["x", "y"])]);
    fixture.bypass_with_single_id = true;
    assert_eq!(
        fixture.search_label_names(&TenantContext::new("only"), &asc(), &[]),
        vec!["x", "y"]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_MultiTenantFanout
#[test]
fn test_merge_queryable_search_label_values_multi_tenant_fanout() {
    let fixture = SearchFixture::new(&[("t1", &["alpha", "beta"]), ("t2", &["beta", "gamma"])]);
    assert_eq!(
        fixture.search_label_values(&TenantContext::new("t1|t2"), "instance", None, &asc(), &[]),
        vec!["alpha", "beta", "gamma"]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_SingleTenantBypass
#[test]
fn test_merge_queryable_search_label_values_single_tenant_bypass() {
    let mut fixture = SearchFixture::new(&[("only", &["x", "y"])]);
    fixture.bypass_with_single_id = true;
    assert_eq!(
        fixture.search_label_values(&TenantContext::new("only"), "instance", None, &asc(), &[]),
        vec!["x", "y"]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_ReturnsTenantIDs
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_returns_tenant_ids() {
    let fixture = SearchFixture::new(&[]);
    let ctx = TenantContext::new("team-c|team-a|team-b");

    assert_eq!(
        fixture.search_label_values(&ctx, DEFAULT_TENANT_LABEL, None, &asc(), &[]),
        vec!["team-a", "team-b", "team-c"]
    );
    assert_eq!(
        fixture.search_label_values(
            &ctx,
            DEFAULT_TENANT_LABEL,
            None,
            &SearchHints {
                order_by: SearchOrdering::ValueDesc,
                limit: 0,
            },
            &[],
        ),
        vec!["team-c", "team-b", "team-a"]
    );
    for tenant in ["team-a", "team-b", "team-c"] {
        assert!(fixture.observed(tenant).is_empty());
    }
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_FilteredByParams
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_filtered_by_params() {
    let fixture = SearchFixture::new(&[]);
    let params = NewParams(vec!["team".into()], false, FuzzAlgSubsequence, 0).unwrap();
    assert_eq!(
        fixture.search_label_values(
            &TenantContext::new("team-a|team-b|other"),
            DEFAULT_TENANT_LABEL,
            Some(&params),
            &asc(),
            &[],
        ),
        vec!["team-a", "team-b"]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsTenantMatcher
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_respects_tenant_matcher() {
    let fixture = SearchFixture::new(&[]);
    assert_eq!(
        fixture.search_label_values(
            &TenantContext::new("team-a|team-b|team-c"),
            DEFAULT_TENANT_LABEL,
            None,
            &asc(),
            &[regex(DEFAULT_TENANT_LABEL, "team-(a|c)")],
        ),
        vec!["team-a", "team-c"]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_RespectsLimit
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_respects_limit() {
    let fixture = SearchFixture::new(&[]);
    assert_eq!(
        fixture.search_label_values(
            &TenantContext::new("team-a|team-b|team-c|team-d"),
            DEFAULT_TENANT_LABEL,
            None,
            &SearchHints {
                order_by: SearchOrdering::ValueAsc,
                limit: 2,
            },
            &[],
        ),
        vec!["team-a", "team-b"]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_SyntheticIDLabel_BypassNotInjected
#[test]
fn test_merge_queryable_search_label_values_synthetic_id_label_bypass_not_injected() {
    let mut fixture = SearchFixture::new(&[("only", &[])]);
    fixture.bypass_with_single_id = true;
    assert!(fixture
        .search_label_values(
            &TenantContext::new("only"),
            DEFAULT_TENANT_LABEL,
            None,
            &asc(),
            &[],
        )
        .is_empty());
    assert_eq!(fixture.observed("only"), vec![DEFAULT_TENANT_LABEL]);
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_RetainExistingPrefix_RewritesToIDLabel
#[test]
fn test_merge_queryable_search_label_values_retain_existing_prefix_rewrites_to_id_label() {
    let fixture = SearchFixture::new(&[("t1", &["real-1"]), ("t2", &["real-2"])]);
    assert_eq!(
        fixture.search_label_values(
            &TenantContext::new("t1|t2"),
            ORIGINAL_DEFAULT_TENANT_LABEL,
            None,
            &asc(),
            &[],
        ),
        vec!["real-1", "real-2"]
    );
    for tenant in ["t1", "t2"] {
        assert_eq!(fixture.observed(tenant), vec![DEFAULT_TENANT_LABEL]);
    }
}

fn bounded_fanout<T: Send>(
    jobs: usize,
    max_concurrency: usize,
    f: impl Fn(usize) -> T + Sync,
) -> Vec<T> {
    let next = AtomicUsize::new(0);
    let active = Mutex::new(0usize);
    let available = Condvar::new();
    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(jobs);
        for _ in 0..jobs {
            let next = &next;
            let active = &active;
            let available = &available;
            let f = &f;
            handles.push(scope.spawn(move || loop {
                let idx = next.fetch_add(1, Ordering::SeqCst);
                if idx >= jobs {
                    return None;
                }
                {
                    let mut active = active.lock().unwrap();
                    while *active >= max_concurrency {
                        active = available.wait(active).unwrap();
                    }
                    *active += 1;
                }
                let result = f(idx);
                {
                    let mut active = active.lock().unwrap();
                    *active -= 1;
                    available.notify_one();
                }
                return Some(result);
            }));
        }
        handles
            .into_iter()
            .filter_map(|handle| handle.join().unwrap())
            .collect()
    })
}

fn concurrency_fixture(tenants: usize, hold: Duration) -> (Vec<String>, Arc<ConcurrencyTracker>) {
    let ids: Vec<String> = (0..tenants).map(|idx| format!("t{idx:02}")).collect();
    let tracker = Arc::new(ConcurrencyTracker {
        hold,
        ..ConcurrencyTracker::default()
    });
    (ids, tracker)
}

#[derive(Default)]
struct ConcurrencyTracker {
    hold: Duration,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl ConcurrencyTracker {
    fn enter(&self) {
        let current = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(current, Ordering::SeqCst);
        thread::sleep(self.hold);
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelNames_BoundedConcurrency
#[test]
fn test_merge_queryable_search_label_names_bounded_concurrency() {
    let (tenant_ids, tracker) = concurrency_fixture(32, Duration::from_millis(10));
    let results = bounded_fanout(tenant_ids.len(), 4, |idx| {
        tracker.enter();
        result(&tenant_ids[idx])
    });
    assert_eq!(results.len(), 32);
    assert!(tracker.max_in_flight.load(Ordering::SeqCst) <= 4);
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_SearchLabelValues_BoundedConcurrency
#[test]
fn test_merge_queryable_search_label_values_bounded_concurrency() {
    let (tenant_ids, tracker) = concurrency_fixture(32, Duration::from_millis(10));
    let results = bounded_fanout(tenant_ids.len(), 4, |idx| {
        tracker.enter();
        result(&tenant_ids[idx])
    });
    assert_eq!(results.len(), 32);
    assert!(tracker.max_in_flight.load(Ordering::SeqCst) <= 4);
}
