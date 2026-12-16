#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/labelaccess/queryable_exemplar.go and middleware.go.

use mimir_querier::labelaccess::*;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

#[derive(Clone, Default)]
struct MockExemplarQuerier {
    results: Vec<QueryResult>,
    err: Option<String>,
    seen_matchers: std::rc::Rc<std::cell::RefCell<Vec<Vec<LabelMatcher>>>>,
}

impl ExemplarQuerier for MockExemplarQuerier {
    fn select(
        &self,
        _start_ms: i64,
        _end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<QueryResult>, String> {
        *self.seen_matchers.borrow_mut() = matchers.to_vec();
        match &self.err {
            Some(err) => Err(err.clone()),
            None => Ok(self.results.clone()),
        }
    }
}

fn matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::Equal, name, value).unwrap()
}

fn policy(matchers: Vec<LabelMatcher>) -> LabelPolicy {
    LabelPolicy { selector: matchers }
}

fn result(name: &str, method: &str, status: &str) -> QueryResult {
    QueryResult {
        series_labels: Labels::from_strings(&[
            "__name__",
            name,
            "method",
            method,
            "status_code",
            status,
        ]),
        exemplars: vec![Exemplar {
            labels: Labels::from_strings(&["trace_id", "1234"]),
            value: 1234.5,
            timestamp_ms: 1,
        }],
    }
}

// Upstream: pkg/querier/labelaccess/queryable_exemplar_test.go::TestLabelAccessExemplarQueryable_ExemplarQuerier
#[test]
fn test_label_access_exemplar_queryable_exemplar_querier() {
    let tenant = "team-a";
    let policies_for_a = {
        let mut set = LabelPolicySet::new();
        set.insert(tenant, vec![policy(vec![matcher("secret", "false")])]);
        set
    };
    let next = MockExemplarQuerier::default();
    let querier = LabelAccessExemplarQuerier::new(
        policies_to_selectors(policies_for_a.get(tenant).unwrap()),
        next.clone(),
    );
    assert_eq!(querier.selectors().len(), 1);

    let no_policies = LabelPolicySet::new();
    let querier = LabelAccessExemplarQuerier::new(
        policies_to_selectors(no_policies.get("team-b").unwrap_or(&[])),
        next,
    );
    assert!(querier.selectors().is_empty());
}

// Upstream: pkg/querier/labelaccess/queryable_exemplar_test.go::TestLabelAccessExemplarQuerier_Select
#[test]
fn test_label_access_exemplar_querier_select() {
    let results = vec![
        result("series_1", "GET", "500"),
        result("series_1", "POST", "201"),
        result("series_1", "POST", "200"),
    ];
    let upstream = MockExemplarQuerier {
        results: results.clone(),
        ..Default::default()
    };
    let querier = LabelAccessExemplarQuerier::new(Vec::new(), upstream.clone());
    assert_eq!(
        querier
            .select(0, 1, &[vec![matcher("__name__", "series_1")]])
            .unwrap()
            .len(),
        3
    );

    let selectors = vec![
        PromSelector {
            matchers: vec![matcher("method", "GET")],
        },
        PromSelector {
            matchers: vec![matcher("status_code", "200")],
        },
    ];
    let querier = LabelAccessExemplarQuerier::new(selectors, upstream.clone());
    let filtered = querier
        .select(0, 1, &[vec![matcher("__name__", "series_1")]])
        .unwrap();
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[0].series_labels.get("method"), "GET");
    assert_eq!(filtered[1].series_labels.get("status_code"), "200");

    let selectors = vec![PromSelector {
        matchers: vec![matcher("method", "GET"), matcher("status_code", "200")],
    }];
    let querier = LabelAccessExemplarQuerier::new(selectors, upstream.clone());
    let input = vec![
        vec![matcher("__name__", "series_1"), matcher("cluster", "prod")],
        vec![matcher("__name__", "series_2"), matcher("cluster", "prod")],
    ];
    querier.select(0, 1, &input).unwrap();
    let seen = upstream.seen_matchers.borrow();
    for matcher_set in seen.iter() {
        assert!(matcher_set.contains(&matcher("method", "GET")));
        assert!(matcher_set.contains(&matcher("status_code", "200")));
    }

    let failing = MockExemplarQuerier {
        err: Some("things are crashing".into()),
        ..Default::default()
    };
    let selectors = vec![
        PromSelector {
            matchers: vec![matcher("method", "GET")],
        },
        PromSelector {
            matchers: vec![matcher("status_code", "200")],
        },
    ];
    let querier = LabelAccessExemplarQuerier::new(selectors, failing);
    assert!(querier.select(0, 1, &[]).is_err());
}

// Upstream: pkg/querier/labelaccess/middleware_test.go::Test_labelAccessMiddleware_Wrap
#[test]
fn test_label_access_middleware_wrap() {
    let policies = {
        let mut set = LabelPolicySet::new();
        set.insert("user-2", vec![policy(vec![matcher("foo", "car")])]);
        set
    };
    for endpoint in [
        "/cardinality/label_values",
        "/cardinality/label_names",
        "/cardinality/active_series",
    ] {
        let err = check_endpoint(endpoint, &policies).unwrap_err();
        assert_eq!(err, format!("{endpoint} endpoint doesn't support access policies with label-based access control"));
    }
    assert!(check_endpoint("/any-url", &policies).is_ok());
    assert!(check_endpoint("/cardinality/label_names", &LabelPolicySet::new()).is_ok());

    let values = vec!["user-2:%7Bfoo=%22car%22%7D".to_string()];
    let extracted = extract_from_header_values(&values).unwrap();
    assert_eq!(extracted, policies);
    assert!(extract_from_header_values(&["bad".to_string()]).is_err());
}

// Upstream: pkg/querier/labelaccess/middleware_test.go::TestLabelAccessExtractor
#[test]
fn test_label_access_extractor() {
    let values = vec![
        "user-1:%7Bfoo=%22bar-1%22%7D".to_string(),
        "user-2:%7Bfoo=%22bar-2%22%7D".to_string(),
    ];
    let policies = extract_from_header_values(&values).unwrap();
    assert_eq!(
        policies.get("user-1").unwrap()[0].selector[0],
        matcher("foo", "bar-1")
    );
    assert_eq!(
        policies.get("user-2").unwrap()[0].selector[0],
        matcher("foo", "bar-2")
    );
    assert!(extract_from_header_values(&[]).unwrap().is_empty());
}
