#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/labelaccess/propagation.go.

use mimir_querier::labelaccess::*;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

fn matcher(match_type: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value).unwrap()
}

fn policy(matchers: Vec<LabelMatcher>) -> LabelPolicy {
    LabelPolicy { selector: matchers }
}

fn policy_set(entries: &[(&str, Vec<LabelPolicy>)]) -> LabelPolicySet {
    let mut set = LabelPolicySet::new();
    for (tenant, policies) in entries {
        set.insert(*tenant, policies.clone());
    }
    set
}

// Upstream: pkg/labelaccess/propagation_test.go::TestPolicyHTTPHeaderValue
#[test]
fn test_policy_http_header_value() {
    let original = policy(vec![matcher(MatchType::Equal, "test_name", "test_value")]);
    let header = policy_to_header_value("test-instance", &original).unwrap();
    let (instance, decoded) = policy_from_header_value(&header).unwrap();
    assert_eq!(instance, "test-instance");
    assert_eq!(decoded.selector.len(), 1);
    assert!(policy_from_header_value("test-instance:xxx/yyy").is_err());

    let invalid = policy(vec![matcher(MatchType::RegexNotMatch, "", "test_value")]);
    let header = policy_to_header_value("test-instance", &invalid).unwrap();
    assert!(policy_from_header_value(&header).is_err());
}

// Upstream: pkg/labelaccess/propagation_test.go::TestPropagation
#[test]
fn test_propagation() {
    let cases = [
        policy_set(&[(
            "test-instance",
            vec![policy(vec![matcher(
                MatchType::Equal,
                "test_name",
                "test_value",
            )])],
        )]),
        policy_set(&[(
            "test-instance",
            vec![policy(vec![
                matcher(MatchType::Equal, "test_name", "test_value"),
                matcher(MatchType::NotEqual, "test_name_alt", "test_value"),
            ])],
        )]),
    ];
    for expected in cases {
        let values = inject_label_matchers_slice(&expected).unwrap();
        let actual = extract_label_matchers_slice(&values).unwrap();
        assert_eq!(actual, expected);
        let mut joined = values.clone();
        joined.push(values[0].clone());
        assert!(extract_label_matchers_slice(&joined).is_ok());
    }
}

// Upstream: pkg/labelaccess/propagation_test.go::TestPropagationContext
#[test]
fn test_propagation_context() {
    let expected = policy_set(&[(
        "test-instance",
        vec![policy(vec![
            matcher(MatchType::Equal, "test_name", "test_value"),
            matcher(MatchType::NotEqual, "test_name_alt", "test_value"),
        ])],
    )]);
    let ctx = inject_label_access_context(expected.clone());
    assert_eq!(extract_label_matchers_context(&ctx).unwrap(), expected);
    assert!(extract_label_matchers_context(&LabelAccessContext::default()).is_err());
}

// Upstream: pkg/labelaccess/propagation_test.go::TestExtractLabelMatchers
#[test]
fn test_extract_label_matchers() {
    let foo_bar = policy(vec![matcher(MatchType::Equal, "foo", "bar")]);
    let foo_car = policy(vec![matcher(MatchType::Equal, "foo", "car")]);
    let cases: Vec<(Vec<&str>, Option<LabelPolicySet>, Option<LabelAccessError>)> = vec![
        (vec![], Some(LabelPolicySet::new()), None),
        (
            vec!["user-1:%7Bfoo=%22bar%22%7D"],
            Some(policy_set(&[("user-1", vec![foo_bar.clone()])])),
            None,
        ),
        (
            vec!["user-1:%7B%7D"],
            Some(policy_set(&[("user-1", vec![LabelPolicy::default()])])),
            None,
        ),
        (
            vec![
                "user-1:%7Bfoo=%22bar%22%7D,user-2:%7Bfoo=%22bar%22%7D,user-1:%7Bfoo=%22car%22%7D",
            ],
            Some(policy_set(&[
                ("user-1", vec![foo_bar.clone(), foo_car.clone()]),
                ("user-2", vec![foo_bar.clone()]),
            ])),
            None,
        ),
        (
            vec![
                "user-1:%7Bfoo=%22bar%22%7D,user-2:%7Bfoo=%22bar%22%7D,user-1:%7Bfoo=%22car%22%7D",
                "user-2:%7Bfoo=%22car%22%7D",
            ],
            Some(policy_set(&[
                ("user-1", vec![foo_bar.clone(), foo_car.clone()]),
                ("user-2", vec![foo_bar.clone(), foo_car.clone()]),
            ])),
            None,
        ),
        (
            vec!["user-1:%7Bfoo=%22bar%22%7D,"],
            None,
            Some(LabelAccessError::InvalidHeaderParse),
        ),
        (vec![""], None, Some(LabelAccessError::InvalidHeaderParse)),
        (
            vec!["%7Bfoo=%22bar%22%7D"],
            None,
            Some(LabelAccessError::InvalidHeaderParse),
        ),
        (
            vec!["user-1:%%7Bfoo=%22bar%22%7D"],
            None,
            Some(LabelAccessError::InvalidHeaderEscape),
        ),
        (
            vec!["user-1:{foo==\"bar\"}"],
            None,
            Some(LabelAccessError::InvalidSelector),
        ),
    ];
    for (values, expected, error) in cases {
        let values: Vec<String> = values.into_iter().map(str::to_string).collect();
        let result = extract_label_matchers_slice(&values);
        match error {
            Some(expected_error) => {
                assert_eq!(result.as_ref().err(), Some(&expected_error));
                assert_eq!(result.unwrap_or_default(), LabelPolicySet::new());
            }
            None => assert_eq!(result.unwrap(), expected.unwrap()),
        }
    }
}

// Upstream: pkg/labelaccess/propagation_test.go::TestHashCollisionResistance
#[test]
fn test_hash_collision_resistance() {
    let foo_bar = policy(vec![matcher(MatchType::Equal, "foo", "bar")]);
    let mut hashes = std::collections::HashSet::new();
    for idx in 0..50_000 {
        let set = policy_set(&[(
            Box::leak(format!("billing{idx}").into_boxed_str()),
            vec![foo_bar.clone()],
        )]);
        hashes.insert(set.hash());
    }
    assert_eq!(hashes.len(), 50_000);
}
