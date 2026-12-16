#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/streaminglabelvalues/params.go and filters.go.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

use mimir_querier::streaminglabelvalues::filters::{
    build_filter, build_filter_or, new_filter_contains, new_filter_jaro, new_filter_subsequence,
    CaseFoldingFilter, Filter,
};
use mimir_querier::streaminglabelvalues::params::{
    FuzzAlg, FuzzAlgJaroWinkler, FuzzAlgSubsequence, FuzzAlgSubstring, FuzzAlgSubstringLeft,
    NewParams, Params,
};

fn params(terms: &[&str], case_sensitive: bool, alg: FuzzAlg, threshold: i32) -> Params {
    Params {
        Terms: terms.iter().map(|s| (*s).to_string()).collect(),
        CaseSensitive: case_sensitive,
        FuzzAlg: alg,
        FuzzThreshold: threshold,
    }
}

// Upstream: pkg/streaminglabelvalues/params_test.go::TestNewParamsAcceptsValid
#[test]
fn test_new_params_accepts_valid() {
    let cases = vec![
        params(&[], false, FuzzAlgSubsequence, 0),
        params(&["foo"], false, FuzzAlgSubsequence, 0),
        params(&["foo", "bar"], false, FuzzAlgSubsequence, 0),
        params(&["FOO"], true, FuzzAlgSubsequence, 0),
        params(&["foo"], false, FuzzAlgJaroWinkler, 0),
        params(&["foo"], false, FuzzAlgSubstringLeft, 0),
        params(&["foo"], false, FuzzAlgSubstring, 0),
        params(&["foo"], false, FuzzAlgSubsequence, 0),
        params(&["foo"], false, FuzzAlgSubsequence, 100),
    ];
    for expected in cases {
        let got = NewParams(
            expected.Terms.clone(),
            expected.CaseSensitive,
            expected.FuzzAlg,
            expected.FuzzThreshold,
        )
        .unwrap();
        assert_eq!(got, expected);
    }
}

// Upstream: pkg/streaminglabelvalues/params_test.go::TestNewParamsRejectsInvalid
#[test]
fn test_new_params_rejects_invalid() {
    let cases = [
        (
            vec!["a", "", "b"],
            FuzzAlgSubsequence,
            0,
            "search term 1 is empty",
        ),
        (vec![""], FuzzAlgSubsequence, 0, "search term 0 is empty"),
        (
            vec!["a"],
            FuzzAlgSubsequence,
            150,
            "fuzz threshold 150 out of [0,100]",
        ),
        (
            vec!["a"],
            FuzzAlgSubsequence,
            -1,
            "fuzz threshold -1 out of [0,100]",
        ),
        (vec!["a"], FuzzAlg(99), 0, "unknown fuzz algorithm 99"),
        (
            vec![],
            FuzzAlgSubsequence,
            150,
            "fuzz threshold 150 out of [0,100]",
        ),
        (vec![], FuzzAlg(99), 0, "unknown fuzz algorithm 99"),
    ];
    for (terms, alg, threshold, message) in cases {
        let err = NewParams(
            terms.iter().map(|s| (*s).to_string()).collect(),
            false,
            alg,
            threshold,
        )
        .unwrap_err();
        assert!(
            err.contains(message),
            "{err:?} does not contain {message:?}"
        );
    }
}

fn close(actual: f64, expected: f64) {
    assert!((actual - expected).abs() <= 1e-9, "{actual} != {expected}");
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterContains
#[test]
fn test_filter_contains() {
    let ber_in_kubernetes = 1.0 - 0.9 * 2.0 / 7.0;
    let cases = [
        ("kube", true, "kubernetes", true, 1.0),
        ("ber", true, "kubernetes", true, ber_in_kubernetes),
        ("b", true, "abc", true, 1.0 - 0.9 * 1.0 / 2.0),
        ("x", true, "abcdex", true, 0.1),
        ("Kube", true, "kubernetes", false, 0.0),
        ("Kube", false, "kubernetes", true, 1.0),
        ("xyz", true, "kubernetes", false, 0.0),
        ("k", true, "", false, 0.0),
        ("metric", true, "metric", true, 1.0),
    ];
    for (term, case_sensitive, value, accepted, score) in cases {
        let filter = new_filter_contains(term, case_sensitive, false).unwrap();
        let (got_accepted, got_score) = filter.accept(value);
        assert_eq!(got_accepted, accepted);
        close(got_score, score);
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterContainsAnyPosition
#[test]
fn test_filter_contains_any_position() {
    let cases = [
        ("kube", true, "kubernetes", true, 1.0),
        ("ber", true, "kubernetes", true, 1.0),
        ("x", true, "abcdex", true, 1.0),
        ("Ber", true, "kubernetes", false, 0.0),
        ("Ber", false, "KUBERNETES", true, 1.0),
        ("xyz", true, "kubernetes", false, 0.0),
        ("k", true, "", false, 0.0),
    ];
    for (term, case_sensitive, value, accepted, score) in cases {
        let filter = new_filter_contains(term, case_sensitive, true).unwrap();
        assert_eq!(filter.accept(value), (accepted, score));
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterContainsRejectsEmptyTerm
#[test]
fn test_filter_contains_rejects_empty_term() {
    for any_position in [false, true] {
        let err = new_filter_contains("", true, any_position).err().unwrap();
        assert!(err.to_lowercase().contains("empty"));
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterJaroAcceptsAboveThreshold
#[test]
fn test_filter_jaro_accepts_above_threshold() {
    let cases = [
        ("metric", 0.9, true, "metric", true),
        ("metric", 0.8, true, "metricc", true),
        ("metric", 0.8, true, "totally_unrelated", false),
        ("metric", 0.0, true, "x", true),
        ("Metric", 0.9, false, "metric", true),
    ];
    for (term, threshold, case_sensitive, value, expected) in cases {
        let filter = new_filter_jaro(term, threshold, case_sensitive).unwrap();
        let (accepted, score) = filter.accept(value);
        assert_eq!(accepted, expected);
        if accepted {
            assert!(score >= threshold && score <= 1.0);
        }
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterJaroValidates
#[test]
fn test_filter_jaro_validates() {
    assert!(new_filter_jaro("", 0.5, true).is_err());
    assert!(new_filter_jaro("metric", -0.1, true).is_err());
    assert!(new_filter_jaro("metric", 1.5, true).is_err());
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterJaroExactMatchIsOne
#[test]
fn test_filter_jaro_exact_match_is_one() {
    let filter = new_filter_jaro("metric", 0.5, true).unwrap();
    let (accepted, score) = filter.accept("metric");
    assert!(accepted);
    close(score, 1.0);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterSubsequenceAcceptsAboveThreshold
#[test]
fn test_filter_subsequence_accepts_above_threshold() {
    let cases = [
        ("kub", 0.5, true, "kubernetes", true, 1.0),
        ("abc", 0.5, true, "abc", true, 1.0),
        ("ks", 0.0, true, "kubernetes", true, 0.0),
        ("xyz", 0.0, true, "kubernetes", false, 0.0),
        ("KUB", 0.5, false, "kubernetes", true, 1.0),
    ];
    for (pattern, threshold, case_sensitive, value, expected, expected_score) in cases {
        let filter = new_filter_subsequence(pattern, threshold, case_sensitive).unwrap();
        let (accepted, score) = filter.accept(value);
        assert_eq!(accepted, expected);
        if accepted {
            assert!((0.0..=1.0).contains(&score));
            if expected_score != 0.0 {
                close(score, expected_score);
            }
        }
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterSubsequenceValidates
#[test]
fn test_filter_subsequence_validates() {
    assert!(new_filter_subsequence("", 0.5, true).is_err());
    assert!(new_filter_subsequence("a", -0.1, true).is_err());
    assert!(new_filter_subsequence("a", 1.5, true).is_err());
}

struct ScoreFilter(bool, f64);
impl Filter for ScoreFilter {
    fn accept(&self, _value: &str) -> (bool, f64) {
        (self.0, self.1)
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterOr
#[test]
fn test_filter_or() {
    let filter = build_filter_or(vec![
        Box::new(ScoreFilter(false, 0.0)),
        Box::new(ScoreFilter(true, 0.5)),
        Box::new(ScoreFilter(true, 0.9)),
    ]);
    let (accepted, score) = filter.accept("anything");
    assert!(accepted);
    close(score, 0.9);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterOrAllReject
#[test]
fn test_filter_or_all_reject() {
    let filter = build_filter_or(vec![
        Box::new(ScoreFilter(false, 0.0)),
        Box::new(ScoreFilter(false, 0.0)),
    ]);
    assert_eq!(filter.accept("anything"), (false, 0.0));
}

struct CountingFilter(Arc<Cell<usize>>, f64);
impl Filter for CountingFilter {
    fn accept(&self, _value: &str) -> (bool, f64) {
        self.0.set(self.0.get() + 1);
        (true, self.1)
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestFilterOrShortCircuitsAtPerfectMatch
#[test]
fn test_filter_or_short_circuits_at_perfect_match() {
    let called = Arc::new(Cell::new(0));
    let filter = build_filter_or(vec![
        Box::new(CountingFilter(called.clone(), 1.0)),
        Box::new(CountingFilter(called.clone(), 0.5)),
    ]);
    assert_eq!(filter.accept("anything"), (true, 1.0));
    assert_eq!(called.get(), 1);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterEmptyReturnsNil
#[test]
fn test_build_filter_empty_returns_nil() {
    assert!(build_filter(Some(&Params::default())).unwrap().is_none());
    assert!(build_filter(None).unwrap().is_none());
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterSubsequenceSingleTermPrefixScoresOne
#[test]
fn test_build_filter_subsequence_single_term_prefix_scores_one() {
    let p = params(&["kub"], true, FuzzAlgSubsequence, 0);
    let filter = build_filter(Some(&p)).unwrap().unwrap();
    let (accepted, score) = filter.accept("kubernetes");
    assert!(accepted);
    close(score, 1.0);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterJaroWinklerThresholdZeroIsSubstringOnly
#[test]
fn test_build_filter_jaro_winkler_threshold_zero_is_substring_only() {
    let p = params(&["metric"], true, FuzzAlgJaroWinkler, 0);
    let filter = build_filter(Some(&p)).unwrap().unwrap();
    assert!(filter.accept("metric_a").0);
    assert!(!filter.accept("totally_unrelated").0);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterJaroWinklerWithThresholdComposesFallback
#[test]
fn test_build_filter_jaro_winkler_with_threshold_composes_fallback() {
    let p = params(&["metric"], true, FuzzAlgJaroWinkler, 80);
    let filter = build_filter(Some(&p)).unwrap().unwrap();
    let (accepted, score) = filter.accept("metric");
    assert!(accepted);
    close(score, 1.0);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterSubstringAlgorithms
#[test]
fn test_build_filter_substring_algorithms() {
    let ber = 1.0 - 0.9 * 2.0 / 7.0;
    let cases = [
        (FuzzAlgSubstringLeft, true, "berlin", true, 1.0),
        (FuzzAlgSubstringLeft, true, "kubernetes", true, ber),
        (FuzzAlgSubstringLeft, true, "b_e_r", false, 0.0),
        (FuzzAlgSubstringLeft, false, "KUBERNETES", true, ber),
        (FuzzAlgSubstring, true, "berlin", true, 1.0),
        (FuzzAlgSubstring, true, "kubernetes", true, 1.0),
        (FuzzAlgSubstring, true, "b_e_r", false, 0.0),
        (FuzzAlgSubstring, false, "KUBERNETES", true, 1.0),
    ];
    for (alg, case_sensitive, value, expected_accepted, expected_score) in cases {
        for threshold in [0, 50, 100] {
            let p = params(&["ber"], case_sensitive, alg, threshold);
            let filter = build_filter(Some(&p)).unwrap().unwrap();
            let (accepted, score) = filter.accept(value);
            assert_eq!(accepted, expected_accepted);
            close(score, expected_score);
        }
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterMultipleTermsORed
#[test]
fn test_build_filter_multiple_terms_ored() {
    let p = params(&["foo", "bar"], true, FuzzAlgSubsequence, 0);
    let filter = build_filter(Some(&p)).unwrap().unwrap();
    assert!(filter.accept("foobaz").0);
    assert!(filter.accept("barbaz").0);
    assert!(!filter.accept("xyz").0);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterDividesThresholdBy100
#[test]
fn test_build_filter_divides_threshold_by_100() {
    let p = params(&["metric"], true, FuzzAlgJaroWinkler, 80);
    let filter = build_filter(Some(&p)).unwrap().unwrap();
    let (accepted, score) = filter.accept("metric");
    assert!(accepted);
    close(score, 1.0);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterCaseInsensitiveWrapsAtORRoot
#[test]
fn test_build_filter_case_insensitive_wraps_at_or_root() {
    let p = params(&["FOO", "Bar"], false, FuzzAlgSubsequence, 0);
    let filter = build_filter(Some(&p)).unwrap().unwrap();
    assert!(filter.as_any().is::<CaseFoldingFilter>());
    assert!(filter.accept("FOOBAR").0);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestBuildFilterCaseSensitiveReturnsLeafDirectly
#[test]
fn test_build_filter_case_sensitive_returns_leaf_directly() {
    let p = params(&["foo"], true, FuzzAlgSubsequence, 0);
    let filter = build_filter(Some(&p)).unwrap().unwrap();
    assert!(!filter.as_any().is::<CaseFoldingFilter>());
}

struct RecordingFilter {
    score: f64,
    seen: Rc<RefCell<Vec<String>>>,
}
impl Filter for RecordingFilter {
    fn accept(&self, value: &str) -> (bool, f64) {
        self.seen.borrow_mut().push(value.to_string());
        (self.score > 0.0, self.score)
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestCaseFoldingFilterFoldsOncePerAcceptAndPassesLoweredValue
#[test]
fn test_case_folding_filter_folds_once_per_accept_and_passes_lowered_value() {
    let seen = Rc::new(RefCell::new(Vec::new()));
    let recording = Box::new(RecordingFilter {
        score: 1.0,
        seen: seen.clone(),
    });
    let filter = CaseFoldingFilter::new(recording);
    for value in ["FOO", "Bar", "alreadyLower"] {
        filter.accept(value);
    }
    assert_eq!(*seen.borrow(), vec!["foo", "bar", "alreadylower"]);
}

// Upstream: pkg/streaminglabelvalues/filters_test.go::TestCaseFoldingFilterFeedsORChildrenLoweredValue
#[test]
fn test_case_folding_filter_feeds_or_children_lowered_value() {
    let first_seen = Rc::new(RefCell::new(Vec::new()));
    let second_seen = Rc::new(RefCell::new(Vec::new()));
    let first = Box::new(RecordingFilter {
        score: 0.5,
        seen: first_seen.clone(),
    });
    let second = Box::new(RecordingFilter {
        score: 0.5,
        seen: second_seen.clone(),
    });
    let filter = CaseFoldingFilter::new(build_filter_or(vec![first, second]));
    filter.accept("MIXEDCase_Value");
    assert_eq!(*first_seen.borrow(), vec!["mixedcase_value"]);
    assert_eq!(*second_seen.borrow(), vec!["mixedcase_value"]);
}
