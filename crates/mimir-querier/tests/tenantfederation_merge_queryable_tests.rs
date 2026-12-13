#![allow(warnings)]

//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_queryable_test.go

use std::collections::{BTreeMap, BTreeSet};

use mimir_promql::engine::storage::{
    ChunkIterator, Sample, SampleValueKind, SelectHints, Series, SeriesSet,
};
use mimir_querier::tenantfederation::tracing_hooks::TenantSpanCapture;
use mimir_querier::tenantfederation::{
    default_multi_tenant_select_func, filter_values_by_matchers, metadata_tenant_jobs,
    set_labels_retain_existing, tracing_hooks::record_tenant_span, AddLabelsSeriesSet,
    MergeSeriesSet, MultiTenantResolver, SelectMergeQuerier, TenantContext, TenantResolver,
    DEFAULT_TENANT_LABEL,
};
use mimir_tsdb::labels::{Label, Labels};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::postings::LabelHints;

const SERIES_WITH_LABEL_NAMES: &str = "series_with_label_names";
const MOCK_MATCHERS_NOT_IMPLEMENTED: &str =
    "matchers are not implemented in the mockTenantQueryable";
const ORIGINAL_DEFAULT_TENANT_LABEL: &str = "original___tenant_id__";

fn eq(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::Equal, name, value).unwrap()
}

fn neq(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::NotEqual, name, value).unwrap()
}

fn regex(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::RegexMatch, name, value).unwrap()
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

fn ids(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_string()).collect()
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

#[derive(Clone)]
struct TestSeries {
    labels: Labels,
    samples: Vec<Sample>,
}

impl Series for TestSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(TestChunkIterator {
            samples: self.samples.clone(),
            idx: -1,
        })
    }
}

struct TestChunkIterator {
    samples: Vec<Sample>,
    idx: isize,
}

impl TestChunkIterator {
    fn kind_at(&self, idx: isize) -> SampleValueKind {
        if idx < 0 || idx as usize >= self.samples.len() {
            SampleValueKind::None
        } else {
            self.samples[idx as usize].kind()
        }
    }
}

impl ChunkIterator for TestChunkIterator {
    fn next(&mut self) -> SampleValueKind {
        self.idx += 1;
        let kind = self.kind_at(self.idx);
        if kind == SampleValueKind::None {
            self.idx = self.samples.len() as isize;
        }
        kind
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        let mut idx = 0;
        while idx < self.samples.len() && self.samples[idx].t < t {
            idx += 1;
        }
        self.idx = idx as isize;
        self.kind_at(self.idx)
    }

    fn at(&self) -> Sample {
        if self.idx < 0 || self.idx as usize >= self.samples.len() {
            Sample::default()
        } else {
            self.samples[self.idx as usize].clone()
        }
    }
}

struct MockTenantQuerier;

impl SelectMergeQuerier for MockTenantQuerier {
    fn select(
        &self,
        ctx: &TenantContext,
        id: &str,
        _sort_series: bool,
        _hints: &SelectHints,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        record_tenant_span("mockTenantQuerier.select", &ctx.with_org_id(id));
        Box::new(TestSeriesSet::new(Vec::new(), None, Vec::new()))
    }
}

fn assert_span_exists(
    spans: &[mimir_querier::tenantfederation::tracing_hooks::TenantSpanRecord],
    name: &str,
    tenant_ids: &[&str],
) {
    assert!(
        spans
            .iter()
            .any(|span| span.name == name && span.tenant_ids == tenant_ids),
        "missing span {name} with tenant_ids {tenant_ids:?} in {spans:?}"
    );
}

struct TestSeriesSet {
    series: Vec<TestSeries>,
    idx: isize,
    err: Option<String>,
    warnings: Vec<String>,
}

impl TestSeriesSet {
    fn new(series: Vec<TestSeries>, err: Option<String>, warnings: Vec<String>) -> Self {
        Self {
            series,
            idx: -1,
            err,
            warnings,
        }
    }
}

impl SeriesSet for TestSeriesSet {
    fn next(&mut self) -> bool {
        self.idx += 1;
        self.idx < self.series.len() as isize
    }

    fn at(&self) -> &dyn Series {
        &self.series[self.idx.max(0) as usize]
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }
}

struct Fixture {
    tenants: Vec<&'static str>,
    extra_labels: Vec<(&'static str, &'static str)>,
    warnings: BTreeMap<String, Vec<String>>,
    errors: BTreeMap<String, String>,
    bypass_with_single_id: bool,
}

impl Fixture {
    fn new(tenants: &[&'static str]) -> Self {
        Self {
            tenants: tenants.to_vec(),
            extra_labels: Vec::new(),
            warnings: BTreeMap::new(),
            errors: BTreeMap::new(),
            bypass_with_single_id: false,
        }
    }

    fn ids(&self) -> Vec<String> {
        ids(&self.tenants)
    }

    fn matrix(&self, tenant: &str) -> Vec<Labels> {
        let tenant_label = format!("tenant-{tenant}");
        let host2 = format!("host2.{tenant}");
        let mut first = vec![("instance", "host1"), (tenant_label.as_str(), "static")];
        let mut second = vec![("instance", host2.as_str())];
        first.extend(self.extra_labels.iter().copied());
        second.extend(self.extra_labels.iter().copied());
        vec![labels(&first), labels(&second)]
    }

    fn tenant_select(&self, tenant: &str, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        let series = self
            .matrix(tenant)
            .into_iter()
            .filter(|series_labels| {
                matchers
                    .iter()
                    .all(|matcher| matcher.matches(series_labels.get(&matcher.name)))
            })
            .map(|series_labels| TestSeries {
                labels: series_labels,
                samples: Vec::new(),
            })
            .collect();
        Box::new(TestSeriesSet::new(
            series,
            self.errors.get(tenant).cloned(),
            self.warnings.get(tenant).cloned().unwrap_or_default(),
        ))
    }

    fn select(&self, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        let tenant_ids = self.ids();
        if self.bypass_with_single_id && tenant_ids.len() == 1 {
            return self.tenant_select(&tenant_ids[0], matchers);
        }
        let (matched, filtered) =
            filter_values_by_matchers(DEFAULT_TENANT_LABEL, &tenant_ids, matchers);
        let mut sets: Vec<Box<dyn SeriesSet>> = Vec::new();
        for tenant in &tenant_ids {
            if !matched.contains(tenant) {
                continue;
            }
            let upstream = self.tenant_select(tenant, &filtered);
            sets.push(Box::new(AddLabelsSeriesSet::new(
                upstream,
                vec![Label::new(DEFAULT_TENANT_LABEL, tenant)],
            )));
        }
        Box::new(MergeSeriesSet::new(sets, 0))
    }

    fn tenant_label_names(
        &self,
        tenant: &str,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let mut warnings = self.warnings.get(tenant).cloned().unwrap_or_default();
        let mut results = Vec::new();
        if matchers.len() == 1 && matchers[0].name == SERIES_WITH_LABEL_NAMES {
            if matchers[0].value.is_empty() {
                return Ok((Vec::new(), warnings));
            }
            results = matchers[0].value.split('|').map(str::to_string).collect();
        } else if matchers.len() > 1 {
            warnings.push(MOCK_MATCHERS_NOT_IMPLEMENTED.to_string());
        }
        if let Some(err) = self.errors.get(tenant) {
            return Err(err.clone());
        }
        let names: BTreeSet<String> = self
            .matrix(tenant)
            .iter()
            .flat_map(|series| series.iter().map(|(name, _)| name.to_string()))
            .collect();
        results.extend(names);
        results.sort();
        Ok((results, warnings))
    }

    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<(Vec<String>, Vec<String>), String> {
        let tenant_ids = self.ids();
        if self.bypass_with_single_id && tenant_ids.len() == 1 {
            return self.tenant_label_names(&tenant_ids[0], matchers);
        }
        let (matched, filtered) =
            filter_values_by_matchers(DEFAULT_TENANT_LABEL, &tenant_ids, matchers);
        let mut names = BTreeSet::new();
        let mut warnings = Vec::new();
        for tenant in &tenant_ids {
            if !matched.contains(tenant) {
                continue;
            }
            let (tenant_names, tenant_warnings) = self
                .tenant_label_names(tenant, &filtered)
                .map_err(|err| format!("error querying tenant_id {tenant}: {err}"))?;
            names.extend(tenant_names);
            warnings.extend(
                tenant_warnings
                    .into_iter()
                    .map(|warning| format!("warning querying tenant_id {tenant}: {warning}")),
            );
        }
        let mut names: Vec<String> = names.into_iter().collect();
        let mut pos = names
            .binary_search(&DEFAULT_TENANT_LABEL.to_string())
            .unwrap_or_else(|pos| pos);
        let mut label_to_add = DEFAULT_TENANT_LABEL.to_string();
        if pos < names.len() && names[pos] == DEFAULT_TENANT_LABEL {
            label_to_add = ORIGINAL_DEFAULT_TENANT_LABEL.to_string();
            pos = names.binary_search(&label_to_add).unwrap_or_else(|pos| pos);
        }
        names.insert(pos, label_to_add);
        Ok((names, warnings))
    }

    fn tenant_label_values(
        &self,
        tenant: &str,
        name: &str,
        matchers: &[LabelMatcher],
        hints: &LabelHints,
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let mut warnings = self.warnings.get(tenant).cloned().unwrap_or_default();
        if !matchers.is_empty() {
            warnings.push(MOCK_MATCHERS_NOT_IMPLEMENTED.to_string());
        }
        if let Some(err) = self.errors.get(tenant) {
            return Err(err.clone());
        }
        let values: BTreeSet<String> = self
            .matrix(tenant)
            .iter()
            .filter_map(|series| {
                series
                    .iter()
                    .find(|(label_name, _)| *label_name == name)
                    .map(|(_, value)| value.to_string())
            })
            .collect();
        let values: Vec<String> = values.into_iter().collect();
        Ok((hints.apply_limit(&values), warnings))
    }

    fn label_values(
        &self,
        name: &str,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let tenant_ids = self.ids();
        if self.bypass_with_single_id && tenant_ids.len() == 1 {
            return self.tenant_label_values(
                &tenant_ids[0],
                name,
                matchers,
                &LabelHints::default(),
            );
        }
        let (matched, filtered) =
            filter_values_by_matchers(DEFAULT_TENANT_LABEL, &tenant_ids, matchers);
        if name == DEFAULT_TENANT_LABEL {
            return Ok((
                tenant_ids
                    .iter()
                    .filter(|tenant| matched.contains(*tenant))
                    .cloned()
                    .collect(),
                Vec::new(),
            ));
        }
        let name = if name == ORIGINAL_DEFAULT_TENANT_LABEL {
            DEFAULT_TENANT_LABEL
        } else {
            name
        };
        let mut values = BTreeSet::new();
        let mut warnings = Vec::new();
        for tenant in &tenant_ids {
            if !matched.contains(tenant) {
                continue;
            }
            let (tenant_values, tenant_warnings) = self
                .tenant_label_values(tenant, name, &filtered, &LabelHints::default())
                .map_err(|err| format!("error querying tenant_id {tenant}: {err}"))?;
            values.extend(tenant_values);
            warnings.extend(
                tenant_warnings
                    .into_iter()
                    .map(|warning| format!("warning querying tenant_id {tenant}: {warning}")),
            );
        }
        Ok((values.into_iter().collect(), warnings))
    }
}

fn collect_labels(set: &mut dyn SeriesSet) -> Vec<Labels> {
    let mut out = Vec::new();
    while set.next() {
        out.push(set.at().labels().clone());
    }
    out
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMetadataTenantJobs
#[test]
fn test_metadata_tenant_jobs() {
    let tenant_ids = ids(&["t1", "t2", "t3"]);
    let cases: Vec<(&str, Vec<Vec<LabelMatcher>>, Vec<&str>)> = vec![
        (
            "no selector sets fetches all tenants",
            Vec::new(),
            vec!["t1", "t2", "t3"],
        ),
        (
            "a single set without a tenant matcher fetches all tenants",
            vec![vec![eq("job", "a")]],
            vec!["t1", "t2", "t3"],
        ),
        (
            "a single set scoped to one tenant fetches only that tenant",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t2"), eq("foo", "x")]],
            vec!["t2"],
        ),
        (
            "two sets scoped to the same tenant dedupe to a single fetch",
            vec![
                vec![eq(DEFAULT_TENANT_LABEL, "t2"), eq("foo", "x")],
                vec![eq(DEFAULT_TENANT_LABEL, "t2"), eq("bar", "y")],
            ],
            vec!["t2"],
        ),
        (
            "two sets scoped to distinct tenants union them",
            vec![
                vec![eq(DEFAULT_TENANT_LABEL, "t2")],
                vec![eq(DEFAULT_TENANT_LABEL, "t3")],
            ],
            vec!["t2", "t3"],
        ),
        (
            "multiple sets, none with a tenant matcher, widen to all tenants",
            vec![vec![eq("job", "a")], vec![eq("job", "b")]],
            vec!["t1", "t2", "t3"],
        ),
        (
            "one unscoped set widens the union to all tenants even alongside a scoped set",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t2")], vec![eq("job", "b")]],
            vec!["t1", "t2", "t3"],
        ),
    ];

    for (name, matcher_sets, expected) in cases {
        let mut actual = metadata_tenant_jobs(DEFAULT_TENANT_LABEL, &tenant_ids, &matcher_sets);
        actual.sort();
        assert_eq!(actual, ids(&expected), "{name}");
    }
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestSetLabelsRetainExisting
#[test]
fn test_set_labels_retain_existing() {
    let cases = vec![
        (
            labels(&[("a", "b")]),
            vec![Label::new("c", "d")],
            labels(&[("a", "b"), ("c", "d")]),
        ),
        (
            labels(&[("c", "d")]),
            vec![Label::new("a", "b")],
            labels(&[("a", "b"), ("c", "d")]),
        ),
        (
            labels(&[("a", "b")]),
            vec![Label::new("a", "c")],
            labels(&[("a", "c"), ("original_a", "b")]),
        ),
        (
            labels(&[("a", "b"), ("original_a", "i am lost")]),
            vec![Label::new("a", "d")],
            labels(&[("a", "d"), ("original_a", "b")]),
        ),
    ];

    for (source, additional, expected) in cases {
        assert_eq!(set_labels_retain_existing(&source, &additional), expected);
    }
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_Querier
#[test]
fn test_merge_queryable_querier() {
    let err = MultiTenantResolver::new()
        .tenant_ids(&TenantContext::default())
        .unwrap_err();
    assert_eq!(err.to_string(), "no org id");
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_Select
#[test]
fn test_merge_queryable_select() {
    let three = Fixture::new(&["team-a", "team-b", "team-c"]);
    let mut with_tenant_label = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_tenant_label.extra_labels = vec![(DEFAULT_TENANT_LABEL, "original-value")];
    let mut with_warnings = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_warnings
        .warnings
        .insert("team-b".into(), vec!["don't like them".into()]);
    with_warnings
        .warnings
        .insert("team-c".into(), vec!["out of office".into()]);
    let mut with_error = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_error
        .errors
        .insert("team-b".into(), "failure xyz".into());

    let mut set = three.select(&[]);
    assert_eq!(set.err(), None);
    assert_eq!(collect_labels(set.as_mut()).len(), 6);

    let mut set = three.select(&[neq(DEFAULT_TENANT_LABEL, "team-b")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 4);

    let mut set = three.select(&[eq(DEFAULT_TENANT_LABEL, "team-b")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 2);

    let mut set = three.select(&[eq("instance", "host1")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 3);

    let expected = vec![
        labels(&[
            ("__tenant_id__", "team-a"),
            ("instance", "host1"),
            ("original___tenant_id__", "original-value"),
            ("tenant-team-a", "static"),
        ]),
        labels(&[
            ("__tenant_id__", "team-a"),
            ("instance", "host2.team-a"),
            ("original___tenant_id__", "original-value"),
        ]),
        labels(&[
            ("__tenant_id__", "team-b"),
            ("instance", "host1"),
            ("original___tenant_id__", "original-value"),
            ("tenant-team-b", "static"),
        ]),
        labels(&[
            ("__tenant_id__", "team-b"),
            ("instance", "host2.team-b"),
            ("original___tenant_id__", "original-value"),
        ]),
        labels(&[
            ("__tenant_id__", "team-c"),
            ("instance", "host1"),
            ("original___tenant_id__", "original-value"),
            ("tenant-team-c", "static"),
        ]),
        labels(&[
            ("__tenant_id__", "team-c"),
            ("instance", "host2.team-c"),
            ("original___tenant_id__", "original-value"),
        ]),
    ];
    let mut set = with_tenant_label.select(&[]);
    assert_eq!(collect_labels(set.as_mut()), expected);

    let mut set = with_tenant_label.select(&[
        eq(DEFAULT_TENANT_LABEL, "team-a"),
        eq(DEFAULT_TENANT_LABEL, "team-c"),
    ]);
    assert_eq!(collect_labels(set.as_mut()).len(), 0);

    let mut set = with_tenant_label.select(&[eq(ORIGINAL_DEFAULT_TENANT_LABEL, "original-value")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 6);

    let mut set =
        with_tenant_label.select(&[regex(ORIGINAL_DEFAULT_TENANT_LABEL, "original-value")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 6);

    let mut set = with_tenant_label.select(&[neq(ORIGINAL_DEFAULT_TENANT_LABEL, "original-value")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 0);

    let mut set = with_warnings.select(&[]);
    assert_eq!(set.err(), None);
    assert_eq!(collect_labels(set.as_mut()).len(), 6);
    assert_eq!(
        set.warnings(),
        vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ]
    );

    let set = with_error.select(&[]);
    assert_eq!(
        set.err().as_deref(),
        Some("error querying tenant_id team-b: failure xyz")
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_LabelNames
#[test]
fn test_merge_queryable_label_names() {
    let mut single = Fixture::new(&["team-a"]);
    single.bypass_with_single_id = true;
    assert_eq!(
        single.label_names(&[]).unwrap().0,
        ids(&["instance", "tenant-team-a"])
    );
    assert_eq!(
        single
            .label_names(&[regex(SERIES_WITH_LABEL_NAMES, "bar|foo")])
            .unwrap()
            .0,
        ids(&["bar", "foo", "instance", "tenant-team-a"])
    );

    let single_no_bypass = Fixture::new(&["team-a"]);
    assert_eq!(
        single_no_bypass.label_names(&[]).unwrap().0,
        ids(&["__tenant_id__", "instance", "tenant-team-a"])
    );

    let three = Fixture::new(&["team-a", "team-b", "team-c"]);
    assert_eq!(
        three.label_names(&[]).unwrap().0,
        ids(&[
            "__tenant_id__",
            "instance",
            "tenant-team-a",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );

    let mut with_tenant_label = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_tenant_label.extra_labels = vec![(DEFAULT_TENANT_LABEL, "original-value")];
    assert_eq!(
        with_tenant_label.label_names(&[]).unwrap().0,
        ids(&[
            "__tenant_id__",
            "instance",
            "original___tenant_id__",
            "tenant-team-a",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );

    let mut with_warnings = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_warnings
        .warnings
        .insert("team-b".into(), vec!["don't like them".into()]);
    with_warnings
        .warnings
        .insert("team-c".into(), vec!["out of office".into()]);
    let (names, warnings) = with_warnings.label_names(&[]).unwrap();
    assert_eq!(
        names,
        ids(&[
            "__tenant_id__",
            "instance",
            "tenant-team-a",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ])
    );

    let mut with_error = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_error
        .errors
        .insert("team-b".into(), "failure xyz".into());
    assert_eq!(
        with_error.label_names(&[]).unwrap_err(),
        "error querying tenant_id team-b: failure xyz"
    );

    let (names, warnings) = with_warnings
        .label_names(&[regex(SERIES_WITH_LABEL_NAMES, "bar|foo")])
        .unwrap();
    assert_eq!(
        names,
        ids(&[
            "__tenant_id__",
            "bar",
            "foo",
            "instance",
            "tenant-team-a",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ])
    );

    let (names, warnings) = with_warnings
        .label_names(&[
            eq(DEFAULT_TENANT_LABEL, "team-b"),
            regex(SERIES_WITH_LABEL_NAMES, "bar|foo"),
        ])
        .unwrap();
    assert_eq!(
        names,
        ids(&["__tenant_id__", "bar", "foo", "instance", "tenant-team-b",])
    );
    assert_eq!(
        warnings,
        vec!["warning querying tenant_id team-b: don't like them".to_string()]
    );

    let (names, warnings) = with_warnings
        .label_names(&[
            regex(DEFAULT_TENANT_LABEL, "team-b|team-c"),
            regex(SERIES_WITH_LABEL_NAMES, "bar|foo"),
        ])
        .unwrap();
    assert_eq!(
        names,
        ids(&[
            "__tenant_id__",
            "bar",
            "foo",
            "instance",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ])
    );

    let (names, warnings) = with_warnings
        .label_names(&[
            eq(DEFAULT_TENANT_LABEL, "team-b"),
            regex(SERIES_WITH_LABEL_NAMES, DEFAULT_TENANT_LABEL),
        ])
        .unwrap();
    assert_eq!(
        names,
        ids(&[
            "__tenant_id__",
            "instance",
            "original___tenant_id__",
            "tenant-team-b",
        ])
    );
    assert_eq!(
        warnings,
        vec!["warning querying tenant_id team-b: don't like them".to_string()]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_LabelValues
#[test]
fn test_merge_queryable_label_values() {
    let mut single = Fixture::new(&["team-a"]);
    single.bypass_with_single_id = true;
    assert_eq!(
        single.label_values("instance", &[]).unwrap().0,
        ids(&["host1", "host2.team-a"])
    );
    assert!(single
        .label_values(DEFAULT_TENANT_LABEL, &[])
        .unwrap()
        .0
        .is_empty());

    let single_no_bypass = Fixture::new(&["team-a"]);
    assert_eq!(
        single_no_bypass.label_values("instance", &[]).unwrap().0,
        ids(&["host1", "host2.team-a"])
    );
    assert_eq!(
        single_no_bypass
            .label_values(DEFAULT_TENANT_LABEL, &[])
            .unwrap()
            .0,
        ids(&["team-a"])
    );

    let three = Fixture::new(&["team-a", "team-b", "team-c"]);
    assert_eq!(
        three.label_values("instance", &[]).unwrap().0,
        ids(&["host1", "host2.team-a", "host2.team-b", "host2.team-c"])
    );
    let (values, warnings) = three
        .label_values("instance", &[eq("instance", "host2.team-b")])
        .unwrap();
    assert_eq!(
        values,
        ids(&["host1", "host2.team-a", "host2.team-b", "host2.team-c"])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            format!("warning querying tenant_id team-a: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
            format!("warning querying tenant_id team-b: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
            format!("warning querying tenant_id team-c: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
        ])
    );
    assert!(three
        .label_values(
            "instance",
            &[
                eq(DEFAULT_TENANT_LABEL, "team-a"),
                eq(DEFAULT_TENANT_LABEL, "team-c"),
            ],
        )
        .unwrap()
        .0
        .is_empty());
    assert_eq!(
        three
            .label_values("instance", &[eq(DEFAULT_TENANT_LABEL, "team-b")])
            .unwrap()
            .0,
        ids(&["host1", "host2.team-b"])
    );
    assert_eq!(
        three.label_values(DEFAULT_TENANT_LABEL, &[]).unwrap().0,
        ids(&["team-a", "team-b", "team-c"])
    );
    assert_eq!(
        three
            .label_values(DEFAULT_TENANT_LABEL, &[neq(DEFAULT_TENANT_LABEL, "team-b")],)
            .unwrap()
            .0,
        ids(&["team-a", "team-c"])
    );
    assert_eq!(
        three
            .label_values(DEFAULT_TENANT_LABEL, &[eq(DEFAULT_TENANT_LABEL, "team-b")],)
            .unwrap()
            .0,
        ids(&["team-b"])
    );

    let mut with_tenant_label = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_tenant_label.extra_labels = vec![(DEFAULT_TENANT_LABEL, "original-value")];
    assert_eq!(
        with_tenant_label.label_values("instance", &[]).unwrap().0,
        ids(&["host1", "host2.team-a", "host2.team-b", "host2.team-c"])
    );
    assert_eq!(
        with_tenant_label
            .label_values(DEFAULT_TENANT_LABEL, &[])
            .unwrap()
            .0,
        ids(&["team-a", "team-b", "team-c"])
    );
    assert_eq!(
        with_tenant_label
            .label_values(ORIGINAL_DEFAULT_TENANT_LABEL, &[])
            .unwrap()
            .0,
        ids(&["original-value"])
    );
    let (values, warnings) = with_tenant_label
        .label_values(
            ORIGINAL_DEFAULT_TENANT_LABEL,
            &[eq(ORIGINAL_DEFAULT_TENANT_LABEL, "original-value")],
        )
        .unwrap();
    assert_eq!(values, ids(&["original-value"]));
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            format!("warning querying tenant_id team-a: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
            format!("warning querying tenant_id team-b: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
            format!("warning querying tenant_id team-c: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
        ])
    );

    let mut with_warnings = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_warnings
        .warnings
        .insert("team-b".into(), vec!["don't like them".into()]);
    with_warnings
        .warnings
        .insert("team-c".into(), vec!["out of office".into()]);
    let (values, warnings) = with_warnings.label_values("instance", &[]).unwrap();
    assert_eq!(
        values,
        ids(&["host1", "host2.team-a", "host2.team-b", "host2.team-c"])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ])
    );
    let (values, warnings) = with_warnings
        .label_values(DEFAULT_TENANT_LABEL, &[])
        .unwrap();
    assert_eq!(values, ids(&["team-a", "team-b", "team-c"]));
    assert!(warnings.is_empty());

    let mut with_error = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_error
        .errors
        .insert("team-b".into(), "failure xyz".into());
    assert_eq!(
        with_error.label_values("instance", &[]).unwrap_err(),
        "error querying tenant_id team-b: failure xyz"
    );
    assert_eq!(
        with_error
            .label_values(DEFAULT_TENANT_LABEL, &[])
            .unwrap()
            .0,
        ids(&["team-a", "team-b", "team-c"])
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestTracingMergeQueryable
#[test]
fn test_tracing_merge_queryable() {
    let _capture = TenantSpanCapture::start();
    let ctx = TenantContext::new("team-a|team-b");
    let mut set = default_multi_tenant_select_func(
        &ctx,
        &ids(&["team-a", "team-b"]),
        &MockTenantQuerier,
        DEFAULT_TENANT_LABEL,
        16,
        false,
        &SelectHints::default(),
        &[],
    );

    assert!(set.err().is_none());
    assert!(!set.next());

    let spans = mimir_querier::tenantfederation::tracing_hooks::take_recorded_spans();
    assert_span_exists(&spans, "mergeQuerier.Select", &["team-a", "team-b"]);
    assert_span_exists(&spans, "mockTenantQuerier.select", &["team-a"]);
    assert_span_exists(&spans, "mockTenantQuerier.select", &["team-b"]);
}
