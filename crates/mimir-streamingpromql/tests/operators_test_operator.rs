#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/test_operator_test.go::TestTestOperator_MatchesHandlesAbsentLabels

use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

#[test]
fn matches_handles_absent_labels() {
    let series_without_service = Labels::from_pairs([("env", "prod"), ("node", "host-1")]);
    let matcher_without_empty =
        LabelMatcher::new(MatchType::RegexMatch, "service", "checkout|payments")
            .expect("valid matcher");
    let matcher_with_empty =
        LabelMatcher::new(MatchType::RegexMatch, "service", "|checkout|payments")
            .expect("valid matcher");

    assert!(!TestOperator::matches(
        &series_without_service,
        std::slice::from_ref(&matcher_without_empty)
    ));
    assert!(TestOperator::matches(
        &series_without_service,
        std::slice::from_ref(&matcher_with_empty)
    ));

    let series_with_service = Labels::from_pairs([("env", "prod"), ("service", "checkout")]);
    assert!(TestOperator::matches(
        &series_with_service,
        std::slice::from_ref(&matcher_without_empty)
    ));
    assert!(TestOperator::matches(
        &series_with_service,
        std::slice::from_ref(&matcher_with_empty)
    ));

    let series_with_other_service = Labels::from_pairs([("env", "prod"), ("service", "unknown")]);
    assert!(!TestOperator::matches(
        &series_with_other_service,
        &[matcher_without_empty]
    ));
    assert!(!TestOperator::matches(
        &series_with_other_service,
        &[matcher_with_empty]
    ));
}
