//! Ported from github.com/grafana/mimir/pkg/ruler/ruler_test.go,
//! manager_test.go, mapper_test.go and api_test.go.

use std::collections::HashMap;
use std::time::Duration;

use crate::manager::{
    apply_rule_group_limits, filter_rule_groups_by_enabled, filter_rule_groups_by_not_empty_users,
    filter_rule_groups_by_not_missing,
};
use crate::test_support::{TestLimitValues, TestLimits};
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};

fn rule(record: &str, alert: &str, expr: &str) -> RuleDesc {
    RuleDesc {
        record: record.into(),
        alert: alert.into(),
        expr: expr.into(),
        ..Default::default()
    }
}

fn group(name: &str, user: &str, rules: Vec<RuleDesc>) -> RuleGroupDesc {
    RuleGroupDesc {
        name: name.into(),
        namespace: "test".into(),
        user: user.into(),
        rules,
        ..Default::default()
    }
}

#[test]
fn filter_rule_groups_by_not_empty_users_removes_empty() {
    let mut configs = HashMap::new();
    configs.insert("user1".to_string(), vec![]);
    configs.insert(
        "user2".to_string(),
        vec![group("g", "user2", vec![rule("r", "", "up")])],
    );
    let (filtered, removed) = filter_rule_groups_by_not_empty_users(&configs);
    assert!(filtered.contains_key("user2"));
    assert!(removed.contains("user1"));
}

#[test]
fn filter_rule_groups_by_enabled_respects_tenant_flags() {
    let mut configs = HashMap::new();
    configs.insert(
        "user1".to_string(),
        vec![group(
            "g",
            "user1",
            vec![rule("r", "", "up"), rule("", "a", "up")],
        )],
    );
    let mut limits = TestLimits::new();
    limits.tenants.insert(
        "user1".to_string(),
        TestLimitValues {
            alerting_enabled: false,
            ..Default::default()
        },
    );
    let filtered = filter_rule_groups_by_enabled(&configs, &limits);
    assert_eq!(filtered["user1"][0].rules.len(), 1);
    assert_eq!(filtered["user1"][0].rules[0].record, "r");
}

#[test]
fn filter_missing_groups_by_key() {
    let mut configs = HashMap::new();
    configs.insert(
        "user1".to_string(),
        vec![group("g", "user1", vec![rule("r", "", "up")])],
    );
    let missing = vec![group("g", "user1", vec![])];
    let filtered = filter_rule_groups_by_not_missing(&configs, &missing);
    assert!(filtered.is_empty());
}

#[test]
fn apply_rule_group_limits_adjusts_interval_and_limit() {
    let mut configs = HashMap::new();
    let mut g = group("g", "user1", vec![rule("r", "", "up")]);
    g.interval.0 = 10_000_000_000;
    g.limit = 0;
    configs.insert("user1".to_string(), vec![g]);
    let mut limits = TestLimits::new();
    limits.defaults = TestLimitValues {
        min_interval: Duration::from_secs(20),
        max_results: 100,
        ..Default::default()
    };
    let cfg = crate::Config::default();
    let adjusted = apply_rule_group_limits(&configs, &limits, &cfg);
    assert_eq!(adjusted["user1"][0].interval.0, 20_000_000_000);
    assert_eq!(adjusted["user1"][0].limit, 100);
}
