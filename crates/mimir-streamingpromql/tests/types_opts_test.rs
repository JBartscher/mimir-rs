#![allow(clippy::unwrap_used)]
use mimir_streamingpromql::types::{parse_explain_values, ExplainValue};

// Upstream: pkg/streamingpromql/types/opts_test.go::TestParseExplainValues
#[test]
fn test_parse_explain_values() {
    assert!(parse_explain_values(&[]).is_empty());
    assert_eq!(
        vec![ExplainValue::Cost],
        parse_explain_values(&["bogus".to_string(), "cost".to_string()])
    );
    assert_eq!(
        vec![ExplainValue::Cost],
        parse_explain_values(&["cost".to_string(), "cost".to_string()])
    );
    assert_eq!(
        vec![ExplainValue::Cost],
        parse_explain_values(&["Cost".to_string()])
    );
}
