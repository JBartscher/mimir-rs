#![allow(clippy::unwrap_used)]
use mimirtool::rules::compare::{
    compare_groups, rules_equal, NamespaceChange, NamespaceChangeOperation, NamespaceState,
    UpdatedRuleGroup, ERR_DIFF_EVALUATION_DELAY, ERR_DIFF_QUERY_OFFSET, ERR_DIFF_RULE_LEN,
    ERR_DIFF_RW_CONFIGS, ERR_DIFF_SOURCE_TENANTS,
};
use mimirtool::rules::parser::{parse_files, RuleNamespace};
use mimirtool::rules::rules::{aggregate_by, check_recording_rules, lint_expressions};
use mimirtool::rules::rwrulefmt::{RemoteWriteConfig, Rule, RuleGroup, MIMIR_BACKEND};

fn testdata(name: &str) -> String {
    format!("{}/testdata/rules/{name}", env!("CARGO_MANIFEST_DIR"))
}

fn make_rule(record: &str, alert: &str, expr: &str) -> Rule {
    Rule {
        record: record.to_string(),
        alert: alert.to_string(),
        expr: expr.to_string(),
        ..Default::default()
    }
}

fn make_group(name: &str, rules: Vec<Rule>) -> RuleGroup {
    RuleGroup {
        name: name.to_string(),
        rules,
        ..Default::default()
    }
}

fn make_namespace(namespace: &str, groups: Vec<RuleGroup>) -> RuleNamespace {
    RuleNamespace {
        namespace: namespace.to_string(),
        groups,
        ..Default::default()
    }
}

fn string_map(pairs: &[(&str, &str)]) -> Option<indexmap::IndexMap<String, String>> {
    Some(
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    )
}

fn compare_namespace(got: &RuleNamespace, want: &RuleNamespace) -> Result<(), String> {
    if got.namespace != want.namespace {
        return Err(format!(
            "namespaces do not match, actual={} expected={}",
            got.namespace, want.namespace
        ));
    }
    if got.groups.len() != want.groups.len() {
        return Err(format!(
            "returned namespace does not have the expected number of groups, actual={} expected={}",
            got.groups.len(),
            want.groups.len()
        ));
    }
    for (got, want) in got.groups.iter().zip(&want.groups) {
        if got.name != want.name {
            return Err(format!(
                "actual group with name {} does not match expected group name {}",
                got.name, want.name
            ));
        }
        if got.interval != want.interval {
            return Err(format!(
                "actual group with Interval {} does not match expected group Interval {}",
                got.interval, want.interval
            ));
        }
        if got.rules.len() != want.rules.len() {
            return Err(format!(
                "length of rules do not match, actual={} expected={}",
                got.rules.len(),
                want.rules.len()
            ));
        }
        if got.source_tenants.len() != want.source_tenants.len() {
            return Err(format!(
                "length of source tenants does not match, actual={}, expected={}",
                got.source_tenants.len(),
                want.source_tenants.len()
            ));
        }
        for (index, (got, want)) in got
            .source_tenants
            .iter()
            .zip(&want.source_tenants)
            .enumerate()
        {
            if got != want {
                return Err(format!(
                    "tenant {index} (0-indexed) is different, actual={got}, expected={want}"
                ));
            }
        }
    }
    Ok(())
}

fn aggregate_by_with_filter(
    namespace: &mut RuleNamespace,
    label: &str,
    apply_to: impl Fn(&RuleGroup, &Rule) -> bool,
) -> Result<(usize, usize), String> {
    let mut count = 0;
    let mut modified = 0;
    for group_index in 0..namespace.groups.len() {
        for rule_index in 0..namespace.groups[group_index].rules.len() {
            let applies = apply_to(
                &namespace.groups[group_index],
                &namespace.groups[group_index].rules[rule_index],
            );
            if !applies {
                count += 1;
                continue;
            }
            let mut one_rule = RuleNamespace {
                groups: vec![make_group(
                    "",
                    vec![namespace.groups[group_index].rules[rule_index].clone()],
                )],
                ..Default::default()
            };
            let (rule_count, rule_modified) = aggregate_by(&mut one_rule, label)?;
            count += rule_count;
            modified += rule_modified;
            namespace.groups[group_index].rules[rule_index] =
                one_rule.groups.remove(0).rules.remove(0);
        }
    }
    Ok((count, modified))
}

// Upstream: pkg/mimirtool/rules/parser_test.go::TestParseFiles
#[allow(non_snake_case)]
#[test]
fn TestParseFiles() {
    let basic_want = |namespace: &str, group: &str| {
        let mut want = std::collections::BTreeMap::new();
        want.insert(
            namespace.to_string(),
            make_namespace(namespace, vec![make_group(group, vec![Rule::default()])]),
        );
        want
    };
    let mut multiple_want = std::collections::BTreeMap::new();
    multiple_want.insert(
        "example_namespace".to_string(),
        make_namespace(
            "example_namespace",
            vec![make_group("example_rule_group", vec![Rule::default()])],
        ),
    );
    multiple_want.insert(
        "other_example_namespace".to_string(),
        make_namespace(
            "other_example_namespace",
            vec![make_group(
                "other_example_rule_group",
                vec![Rule::default()],
            )],
        ),
    );
    let mut federated_want = std::collections::BTreeMap::new();
    federated_want.insert(
        "example_namespace".to_string(),
        make_namespace(
            "example_namespace",
            vec![RuleGroup {
                source_tenants: vec!["tenant-1".to_string(), "tenant-2".to_string()],
                ..make_group("example_federated_rule_group", vec![Rule::default()])
            }],
        ),
    );

    let cases = vec![
        (
            "basic_file",
            vec![testdata("basic_namespace.yaml")],
            Some(basic_want("example_namespace", "example_rule_group")),
            false,
        ),
        (
            "file_namespace_overlap",
            vec![
                testdata("basic_namespace.yaml"),
                testdata("basic_namespace_repeated.yaml"),
            ],
            None,
            true,
        ),
        (
            "multiple_namespace_file",
            vec![testdata("multiple_namespace.yaml")],
            Some(multiple_want),
            false,
        ),
        (
            "federated_rule_groups",
            vec![testdata("mimir_federated_rules.yaml")],
            Some(federated_want),
            false,
        ),
    ];

    for (name, files, want, want_err) in cases {
        let got = parse_files(MIMIR_BACKEND, &files);
        assert_eq!(
            got.is_err(),
            want_err,
            "{name}: parse_files error = {got:?}"
        );
        let Some(want) = want else {
            continue;
        };
        let got = got.unwrap();
        for (key, got_namespace) in &got {
            let want_namespace = want
                .get(key)
                .unwrap_or_else(|| panic!("{name}: namespace {key} found and not expected"));
            compare_namespace(got_namespace, want_namespace)
                .unwrap_or_else(|err| panic!("{name}: namespaces do not match, err={err}"));
        }
        for key in want.keys() {
            assert!(
                got.contains_key(key),
                "{name}: namespace {key} wanted but not found"
            );
        }
    }
}

// Upstream: pkg/mimirtool/rules/compare_test.go::TestNamespaceChange_ToOperations
#[allow(non_snake_case)]
#[test]
fn TestNamespaceChange_ToOperations() {
    let group1a = RuleGroup {
        interval: 10,
        ..make_group("group-1", vec![])
    };
    let group1b = RuleGroup {
        interval: 20,
        ..make_group("group-1", vec![])
    };
    let group2a = RuleGroup {
        interval: 10,
        ..make_group("group-2", vec![])
    };
    let group2b = RuleGroup {
        interval: 20,
        ..make_group("group-2", vec![])
    };
    let group3a = RuleGroup {
        interval: 30,
        ..make_group("group-3", vec![])
    };
    let group4a = RuleGroup {
        interval: 40,
        ..make_group("group-4", vec![])
    };
    let group5a = RuleGroup {
        interval: 50,
        ..make_group("group-5", vec![])
    };

    let change = NamespaceChange {
        namespace: "test".to_string(),
        groups_updated: vec![
            UpdatedRuleGroup {
                original: group1a,
                new: group1b.clone(),
            },
            UpdatedRuleGroup {
                original: group2a,
                new: group2b.clone(),
            },
        ],
        groups_created: vec![group3a.clone()],
        groups_deleted: vec![group4a.clone(), group5a.clone()],
        ..Default::default()
    };

    assert_eq!(
        vec![
            NamespaceChangeOperation {
                namespace: "test".to_string(),
                state: NamespaceState::Created,
                rule_group: group3a,
            },
            NamespaceChangeOperation {
                namespace: "test".to_string(),
                state: NamespaceState::Updated,
                rule_group: group1b,
            },
            NamespaceChangeOperation {
                namespace: "test".to_string(),
                state: NamespaceState::Updated,
                rule_group: group2b,
            },
            NamespaceChangeOperation {
                namespace: "test".to_string(),
                state: NamespaceState::Deleted,
                rule_group: group4a,
            },
            NamespaceChangeOperation {
                namespace: "test".to_string(),
                state: NamespaceState::Deleted,
                rule_group: group5a,
            },
        ],
        change.to_operations()
    );
}

// Upstream: pkg/mimirtool/rules/compare_test.go::Test_rulesEqual
#[allow(non_snake_case)]
#[test]
fn Test_rulesEqual() {
    let cases = vec![
        (
            "rule_node_identical",
            Rule {
                record: "one".to_string(),
                expr: "up".to_string(),
                annotations: string_map(&[("a", "b"), ("c", "d")]),
                labels: None,
                ..Default::default()
            },
            Rule {
                record: "one".to_string(),
                expr: "up".to_string(),
                annotations: string_map(&[("c", "d"), ("a", "b")]),
                labels: None,
                ..Default::default()
            },
            true,
        ),
        (
            "rule_node_diff",
            Rule {
                record: "one".to_string(),
                expr: "up".to_string(),
                ..Default::default()
            },
            Rule {
                record: "two".to_string(),
                expr: "up".to_string(),
                ..Default::default()
            },
            false,
        ),
        (
            "rule_node_annotations_diff",
            Rule {
                record: "one".to_string(),
                expr: "up".to_string(),
                annotations: string_map(&[("a", "b")]),
                ..Default::default()
            },
            Rule {
                record: "one".to_string(),
                expr: "up".to_string(),
                annotations: string_map(&[("c", "d")]),
                ..Default::default()
            },
            false,
        ),
        (
            "rule_node_annotations_nil_diff",
            Rule {
                record: "one".to_string(),
                expr: "up".to_string(),
                annotations: string_map(&[("a", "b")]),
                ..Default::default()
            },
            Rule {
                record: "one".to_string(),
                expr: "up".to_string(),
                annotations: None,
                ..Default::default()
            },
            false,
        ),
    ];

    for (name, one, two, want) in cases {
        assert_eq!(rules_equal(&one, &two), want, "{name}");
    }
}

// Upstream: pkg/mimirtool/rules/compare_test.go::TestCompareGroups
#[allow(non_snake_case)]
#[test]
fn TestCompareGroups() {
    let rule_one = Rule {
        record: "one".to_string(),
        expr: "up".to_string(),
        annotations: string_map(&[("a", "b"), ("c", "d")]),
        labels: None,
        ..Default::default()
    };
    let group = |name: &str| make_group(name, vec![rule_one.clone()]);
    let localhost = || {
        vec![RemoteWriteConfig {
            url: "localhost".to_string(),
        }]
    };
    let localhost2 = || {
        vec![RemoteWriteConfig {
            url: "localhost2".to_string(),
        }]
    };

    let cases: Vec<(&str, RuleGroup, RuleGroup, Option<&str>)> = vec![
        (
            "identical configs",
            group("example_group"),
            group("example_group"),
            None,
        ),
        (
            "differently ordered source tenants (should still be equivalent)",
            RuleGroup {
                source_tenants: vec!["tenant-2".to_string(), "tenant-1".to_string()],
                ..group("example_group")
            },
            RuleGroup {
                source_tenants: vec!["tenant-1".to_string(), "tenant-2".to_string()],
                ..group("example_group")
            },
            None,
        ),
        (
            "different rule length",
            group("example_group"),
            make_group("example_group", vec![rule_one.clone(), rule_one.clone()]),
            Some(ERR_DIFF_RULE_LEN),
        ),
        (
            "identical rw configs",
            RuleGroup {
                remote_write: localhost(),
                ..group("example_group")
            },
            RuleGroup {
                remote_write: localhost(),
                ..group("example_group")
            },
            None,
        ),
        (
            "different rw config lengths",
            RuleGroup {
                remote_write: localhost(),
                ..group("example_group")
            },
            RuleGroup {
                remote_write: vec![
                    RemoteWriteConfig {
                        url: "localhost".to_string(),
                    },
                    RemoteWriteConfig {
                        url: "localhost".to_string(),
                    },
                ],
                ..group("example_group")
            },
            Some(ERR_DIFF_RW_CONFIGS),
        ),
        (
            "different rw configs",
            RuleGroup {
                remote_write: localhost(),
                ..group("example_group")
            },
            RuleGroup {
                remote_write: localhost2(),
                ..group("example_group")
            },
            Some(ERR_DIFF_RW_CONFIGS),
        ),
        (
            "different source tenants",
            RuleGroup {
                source_tenants: vec!["tenant-1".to_string(), "tenant-3".to_string()],
                ..group("example_group")
            },
            RuleGroup {
                source_tenants: vec!["tenant-1".to_string(), "tenant-2".to_string()],
                ..group("example_group")
            },
            Some(ERR_DIFF_SOURCE_TENANTS),
        ),
        (
            "repeated subset of source tenants",
            RuleGroup {
                source_tenants: vec!["tenant-1".to_string(), "tenant-2".to_string()],
                ..group("example_group")
            },
            RuleGroup {
                source_tenants: vec!["tenant-1".to_string(), "tenant-1".to_string()],
                ..group("example_group")
            },
            Some(ERR_DIFF_SOURCE_TENANTS),
        ),
        (
            "repeated single tenant (tenants should be deduplicated)",
            RuleGroup {
                source_tenants: vec!["tenant-1".to_string()],
                ..group("example_group")
            },
            RuleGroup {
                source_tenants: vec!["tenant-1".to_string(), "tenant-1".to_string()],
                ..group("example_group")
            },
            None,
        ),
        (
            "evaluation delay is set only in one of the two rule groups",
            group("example_group"),
            RuleGroup {
                evaluation_delay: Some(2 * 60 * 1000),
                ..group("example_group")
            },
            Some(ERR_DIFF_EVALUATION_DELAY),
        ),
        (
            "evaluation delay is set in both rule groups but with different value",
            RuleGroup {
                evaluation_delay: Some(5 * 60 * 1000),
                ..group("example_group")
            },
            RuleGroup {
                evaluation_delay: Some(2 * 60 * 1000),
                ..group("example_group")
            },
            Some(ERR_DIFF_EVALUATION_DELAY),
        ),
        (
            "evaluation delay is set in both rule groups with same value",
            RuleGroup {
                evaluation_delay: Some(5 * 60 * 1000),
                ..group("example_group")
            },
            RuleGroup {
                evaluation_delay: Some(5 * 60 * 1000),
                ..group("example_group")
            },
            None,
        ),
        (
            "evaluation delay is set only in one rule group but with zero value (in Mimir ruler we treat it as not being set)",
            group("example_group"),
            RuleGroup {
                evaluation_delay: Some(0),
                ..group("example_group")
            },
            None,
        ),
        (
            "query offset is set only in one of the two rule groups",
            group("example_group"),
            RuleGroup {
                query_offset: Some(2 * 60 * 1000),
                ..group("example_group")
            },
            Some(ERR_DIFF_QUERY_OFFSET),
        ),
        (
            "query offset is set in both rule groups but with different value",
            RuleGroup {
                query_offset: Some(5 * 60 * 1000),
                ..group("example_group")
            },
            RuleGroup {
                query_offset: Some(2 * 60 * 1000),
                ..group("example_group")
            },
            Some(ERR_DIFF_QUERY_OFFSET),
        ),
        (
            "query offset is set in both rule groups with same value",
            RuleGroup {
                query_offset: Some(5 * 60 * 1000),
                ..group("example_group")
            },
            RuleGroup {
                query_offset: Some(5 * 60 * 1000),
                ..group("example_group")
            },
            None,
        ),
        (
            "query offset is set only in one rule group but with zero value (in Mimir ruler we treat it as not being set)",
            group("example_group"),
            RuleGroup {
                query_offset: Some(0),
                ..group("example_group")
            },
            None,
        ),
    ];

    for (name, one, two, expected) in cases {
        assert_eq!(
            compare_groups(&one, &two).err().as_deref(),
            expected,
            "{name}"
        );
    }
}

// Upstream: pkg/mimirtool/rules/rules_test.go::TestAggregateBy
#[allow(non_snake_case)]
#[test]
fn TestAggregateBy() {
    struct Case {
        name: &'static str,
        namespace: RuleNamespace,
        apply_to: Option<fn(&RuleGroup, &Rule) -> bool>,
        expected_expr: Vec<&'static str>,
        count: usize,
        modified: usize,
        expect_err: Option<&'static str>,
    }

    let alert_rule = |alert: &str, expr: &str| make_rule("", alert, expr);
    let group_with = |name: &str, rules: Vec<Rule>| make_group(name, rules);
    let namespace_with = |groups: Vec<RuleGroup>| make_namespace("", groups);
    let group_name_not_count_skipped = |group: &RuleGroup, _: &Rule| group.name != "CountSkipped";

    let cases = vec![
        Case {
            name: "with no rules",
            namespace: RuleNamespace::default(),
            apply_to: None,
            expected_expr: vec![],
            count: 0,
            modified: 0,
            expect_err: None,
        },
        Case {
            name: "no modification",
            namespace: namespace_with(vec![group_with(
                "WithoutAggregation",
                vec![alert_rule("WithoutAggregation", "up != 1")],
            )]),
            apply_to: None,
            expected_expr: vec!["up != 1"],
            count: 1,
            modified: 0,
            expect_err: None,
        },
        Case {
            name: "no change in the query but lints with 'without' in the aggregation",
            namespace: namespace_with(vec![group_with(
                "SkipWithout",
                vec![alert_rule(
                    "SkipWithout",
                    r#"
                        min without (alertmanager) (
                            rate(prometheus_notifications_errors_total{job="default/prometheus"}[5m])
                            /
                            rate(prometheus_notifications_sent_total{job="default/prometheus"}[5m])
                        )
                        * 100
                        > 3"#,
                )],
            )]),
            apply_to: None,
            expected_expr: vec![r#"min without (alertmanager) (rate(prometheus_notifications_errors_total{job="default/prometheus"}[5m]) / rate(prometheus_notifications_sent_total{job="default/prometheus"}[5m])) * 100 > 3"#],
            count: 1,
            modified: 1,
            expect_err: None,
        },
        Case {
            name: "with an aggregation modification",
            namespace: namespace_with(vec![group_with(
                "WithAggregation",
                vec![alert_rule(
                    "WithAggregation",
                    r#"
                        sum(rate(cortex_prometheus_rule_evaluation_failures_total[1m])) by (namespace, job)
                        /
                        sum(rate(cortex_prometheus_rule_evaluations_total[1m])) by (namespace, job)
                        > 0.01"#,
                )],
            )]),
            apply_to: None,
            expected_expr: vec!["sum by (namespace, job, cluster) (rate(cortex_prometheus_rule_evaluation_failures_total[1m])) / sum by (namespace, job, cluster) (rate(cortex_prometheus_rule_evaluations_total[1m])) > 0.01"],
            count: 1,
            modified: 1,
            expect_err: None,
        },
        Case {
            name: "with 'count' as the aggregation",
            namespace: namespace_with(vec![group_with(
                "CountAggregation",
                vec![alert_rule(
                    "CountAggregation",
                    r#"
                        count(count by (gitVersion) (label_replace(kubernetes_build_info{job!~"kube-dns|coredns"},"gitVersion","$1","gitVersion","(v[0-9]*.[0-9]*.[0-9]*).*"))) > 1"#,
                )],
            )]),
            apply_to: None,
            expected_expr: vec![r#"count by (cluster) (count by (gitVersion, cluster) (label_replace(kubernetes_build_info{job!~"kube-dns|coredns"}, "gitVersion", "$1", "gitVersion", "(v[0-9]*.[0-9]*.[0-9]*).*"))) > 1"#],
            count: 1,
            modified: 1,
            expect_err: None,
        },
        Case {
            name: "with vector matching in binary operations",
            namespace: namespace_with(vec![group_with(
                "BinaryExpressions",
                vec![alert_rule(
                    "VectorMatching",
                    r#"count by (cluster, node) (sum by (node, cpu, cluster) (node_cpu_seconds_total{job="default/node-exporter"} * on (namespace, instance) group_left (node) node_namespace_pod:kube_pod_info:))"#,
                )],
            )]),
            apply_to: None,
            expected_expr: vec![r#"count by (cluster, node) (sum by (node, cpu, cluster) (node_cpu_seconds_total{job="default/node-exporter"} * on (namespace, instance, cluster) group_left (node) node_namespace_pod:kube_pod_info:))"#],
            count: 1,
            modified: 1,
            expect_err: None,
        },
        Case {
            name: "with a query skipped",
            namespace: namespace_with(vec![
                group_with(
                    "CountAggregation",
                    vec![alert_rule(
                        "CountAggregation",
                        "count by (namespace) (test_series) > 1",
                    )],
                ),
                group_with(
                    "CountSkipped",
                    vec![alert_rule(
                        "CountSkipped",
                        "count by (namespace) (test_series) > 1",
                    )],
                ),
            ]),
            apply_to: Some(group_name_not_count_skipped as fn(&RuleGroup, &Rule) -> bool),
            expected_expr: vec![
                "count by (namespace, cluster) (test_series) > 1",
                "count by (namespace) (test_series) > 1",
            ],
            count: 2,
            modified: 1,
            expect_err: None,
        },
        Case {
            name: "should not the aggregation label to on() clause if already present in group_left/right()",
            namespace: namespace_with(vec![group_with(
                "Test",
                vec![
                    alert_rule(
                        "TestWithGroupLeft",
                        "(count by (namespace) (metric_1) > 0) * on (namespace) group_left (service) group by (service, namespace) (metric_2)",
                    ),
                    alert_rule(
                        "TestWithGroupLeftAndAggregationLabelAlreadyPresentInOnClause",
                        "(count by (namespace, cluster) (metric_1) > 0) * on (namespace, cluster) group_left (service) group by (service, namespace, cluster) (metric_2)",
                    ),
                    alert_rule(
                        "TestWithGroupLeftAndAggregationLabelAlreadyPresentInGroupLeftClause",
                        "(count by (namespace) (metric_1) > 0) * on (namespace) group_left (cluster) group by (cluster, namespace) (metric_2)",
                    ),
                    alert_rule(
                        "TestWithGroupRight",
                        "(count by (namespace, service) (metric_1) > 0) * on (namespace) group_right (service) group by (namespace) (metric_2)",
                    ),
                    alert_rule(
                        "TestWithGroupRightAndAggregationLabelAlreadyPresentInOnClause",
                        "(count by (namespace, service, cluster) (metric_1) > 0) * on (namespace, cluster) group_right (service) group by (namespace, cluster) (metric_2)",
                    ),
                    alert_rule(
                        "TestWithGroupRightAndAggregationLabelAlreadyPresentInGroupRightClause",
                        "(count by (namespace, service, cluster) (metric_1) > 0) * on (namespace, service) group_right (cluster) group by (namespace, service) (metric_2)",
                    ),
                ],
            )]),
            apply_to: None,
            expected_expr: vec![
                "(count by (namespace, cluster) (metric_1) > 0) * on (namespace, cluster) group_left (service) group by (service, namespace, cluster) (metric_2)",
                "(count by (namespace, cluster) (metric_1) > 0) * on (namespace, cluster) group_left (service) group by (service, namespace, cluster) (metric_2)",
                "(count by (namespace, cluster) (metric_1) > 0) * on (namespace) group_left (cluster) group by (cluster, namespace) (metric_2)",
                "(count by (namespace, service, cluster) (metric_1) > 0) * on (namespace, cluster) group_right (service) group by (namespace, cluster) (metric_2)",
                "(count by (namespace, service, cluster) (metric_1) > 0) * on (namespace, cluster) group_right (service) group by (namespace, cluster) (metric_2)",
                "(count by (namespace, service, cluster) (metric_1) > 0) * on (namespace, service) group_right (cluster) group by (namespace, service, cluster) (metric_2)",
            ],
            count: 6,
            modified: 4,
            expect_err: None,
        },
    ];

    for mut case in cases {
        let result = match case.apply_to {
            Some(apply_to) => aggregate_by_with_filter(&mut case.namespace, "cluster", apply_to),
            None => aggregate_by(&mut case.namespace, "cluster"),
        };
        match case.expect_err {
            Some(expected) => assert_eq!(result.err().as_deref(), Some(expected), "{}", case.name),
            None => {
                let (count, modified) = result.unwrap_or_else(|err| panic!("{}: {err}", case.name));
                assert_eq!(count, case.count, "{}", case.name);
                assert_eq!(modified, case.modified, "{}", case.name);
            }
        }

        let mut expected_index = 0;
        for group in &case.namespace.groups {
            for rule in &group.rules {
                assert_eq!(
                    rule.expr, case.expected_expr[expected_index],
                    "{} (rule {})",
                    case.name, expected_index
                );
                expected_index += 1;
            }
        }
    }
}

// Upstream: pkg/mimirtool/rules/rules_test.go::TestLintExpressions
#[allow(non_snake_case)]
#[test]
fn TestLintExpressions() {
    struct Case {
        name: &'static str,
        expr: &'static str,
        expected: &'static str,
        err: &'static str,
        count: usize,
        modified: usize,
    }

    let cases = vec![
        Case {
            name: "it lints simple expressions",
            expr: "up                                   != 1",
            expected: "up != 1",
            err: "",
            count: 1,
            modified: 1,
        },
        Case {
            name: "it lints aggregations expressions",
            expr: "avg (rate(prometheus_notifications_queue_capacity[5m])) by (cluster, job)",
            expected: "avg by (cluster, job) (rate(prometheus_notifications_queue_capacity[5m]))",
            err: "",
            count: 1,
            modified: 1,
        },
        Case {
            name: "with no opinion",
            expr: "build_tag_info > 1",
            expected: "build_tag_info > 1",
            err: "",
            count: 1,
            modified: 0,
        },
        Case {
            name: "with a complex expression",
            expr: r#"sum by (cluster, namespace) (sum_over_time((rate(loki_distributor_bytes_received_total{job=~".*/distributor"}[1m]) * 60)[1h:1m])) / 1000000000 / 5 * 1 > (sum by (cluster, namespace) (memcached_limit_bytes{job=~".+/memcached"}) / 1000000000)"#,
            expected: r#"sum by (cluster, namespace) (sum_over_time((rate(loki_distributor_bytes_received_total{job=~".*/distributor"}[1m]) * 60)[1h:1m])) / 1000000000 / 5 * 1 > (sum by (cluster, namespace) (memcached_limit_bytes{job=~".+/memcached"}) / 1000000000)"#,
            err: "",
            count: 1,
            modified: 0,
        },
        Case {
            name: "with an invalid expression",
            expr: "it fails",
            expected: "it fails",
            err: "1:4: parse error: unexpected identifier \"fails\"",
            count: 0,
            modified: 0,
        },
    ];

    for case in cases {
        let mut namespace = make_namespace(
            "",
            vec![make_group("", vec![make_rule("", "AName", case.expr)])],
        );

        let result = lint_expressions(&mut namespace);
        let result_expr = namespace.groups[0].rules[0].expr.clone();

        match result {
            Ok((count, modified)) => {
                assert_eq!(count, case.count, "{}", case.name);
                assert_eq!(modified, case.modified, "{}", case.name);
                assert_eq!(result_expr, case.expected, "{}", case.name);
            }
            Err(err) => {
                assert_eq!(case.count, 0, "{}", case.name);
                assert_eq!(case.modified, 0, "{}", case.name);
                assert!(
                    !case.err.is_empty(),
                    "{}: unexpected error {err}",
                    case.name
                );
                assert_eq!(err, case.err, "{}", case.name);
            }
        }
    }
}

// Upstream: pkg/mimirtool/rules/rules_test.go::TestCheckRecordingRules
#[allow(non_snake_case)]
#[test]
fn TestCheckRecordingRules() {
    struct Case {
        name: &'static str,
        rule_name: &'static str,
        count: usize,
        strict: bool,
    }

    let cases = vec![
        Case {
            name: "follows rule name conventions",
            rule_name: "level:metric:operation",
            count: 0,
            strict: false,
        },
        Case {
            name: "doesn't follow rule name conventions",
            rule_name: "level_metric_operation",
            count: 1,
            strict: false,
        },
        Case {
            name: "almost follows rule name conventions",
            rule_name: "level:metric_operation",
            count: 1,
            strict: true,
        },
        Case {
            name: "almost follows rule name conventions",
            rule_name: "level:metric_operation",
            count: 0,
            strict: false,
        },
        Case {
            name: "follows rule name conventions extra",
            rule_name: "level:metric:something_else:operation",
            count: 0,
            strict: false,
        },
    ];

    for case in cases {
        let namespace = make_namespace(
            "",
            vec![make_group(
                "",
                vec![make_rule(case.rule_name, "", "rate(some_metric_total)[5m]")],
            )],
        );

        let count = check_recording_rules(&namespace, case.strict);
        assert_eq!(
            count, case.count,
            "{}: failed rule: {}",
            case.name, case.rule_name
        );
    }
}
