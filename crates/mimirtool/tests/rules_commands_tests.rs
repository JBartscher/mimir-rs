#![allow(clippy::unwrap_used)]
use mimirtool::commands::rules::check_rules;
use mimirtool::rules::compare::{
    execute_namespace_changes, NamespaceChange, NamespaceState, RuleChangeClient, UpdatedRuleGroup,
};
use mimirtool::rules::parser::{parse_files, RuleNamespace};
use mimirtool::rules::rwrulefmt::{Rule, RuleGroup, MIMIR_BACKEND};

#[derive(Default)]
struct RuleCommandClientMock {
    created: std::sync::Mutex<Vec<(String, RuleGroup)>>,
    deleted: std::sync::Mutex<Vec<(String, String)>>,
}

impl RuleChangeClient for RuleCommandClientMock {
    fn create_rule_group(&self, namespace: &str, group: &RuleGroup) -> Result<(), String> {
        self.created
            .lock()
            .unwrap()
            .push((namespace.to_string(), group.clone()));
        Ok(())
    }

    fn delete_rule_group(&self, namespace: &str, group: &str) -> Result<(), String> {
        self.deleted
            .lock()
            .unwrap()
            .push((namespace.to_string(), group.to_string()));
        Ok(())
    }
}

// Upstream: pkg/mimirtool/commands/rules_test.go::TestRuleCommand_executeChanges
#[allow(non_snake_case)]
#[test]
fn TestRuleCommand_executeChanges() {
    let group = |name: &str| RuleGroup {
        name: name.to_string(),
        ..Default::default()
    };
    let group1 = group("group-1");
    let group2 = group("group-2");
    let group3 = group("group-3");
    let group4 = group("group-4");
    let group5 = group("group-5");
    let group6 = group("group-6");

    let changes = vec![
        NamespaceChange {
            namespace: "namespace-1".to_string(),
            state: NamespaceState::Created,
            groups_created: vec![group1.clone()],
            ..Default::default()
        },
        NamespaceChange {
            namespace: "namespace-2".to_string(),
            state: NamespaceState::Created,
            groups_created: vec![group2.clone()],
            ..Default::default()
        },
        NamespaceChange {
            namespace: "namespace-3".to_string(),
            state: NamespaceState::Updated,
            groups_updated: vec![UpdatedRuleGroup {
                new: group3.clone(),
                ..Default::default()
            }],
            ..Default::default()
        },
        NamespaceChange {
            namespace: "namespace-4".to_string(),
            state: NamespaceState::Updated,
            groups_updated: vec![UpdatedRuleGroup {
                new: group4.clone(),
                ..Default::default()
            }],
            ..Default::default()
        },
        NamespaceChange {
            namespace: "namespace-5".to_string(),
            state: NamespaceState::Deleted,
            groups_deleted: vec![group5],
            ..Default::default()
        },
        NamespaceChange {
            namespace: "namespace-6".to_string(),
            state: NamespaceState::Deleted,
            groups_deleted: vec![group6],
            ..Default::default()
        },
    ];

    for concurrency_limit in [1, changes.len()] {
        let client = RuleCommandClientMock::default();
        let result = execute_namespace_changes(&client, &changes, concurrency_limit);
        let client = (
            client.created.into_inner().unwrap(),
            client.deleted.into_inner().unwrap(),
        );
        assert!(
            result.is_ok(),
            "concurrency limit = {concurrency_limit}: {result:?}"
        );

        assert_eq!(
            client.0.len(),
            4,
            "concurrency limit = {concurrency_limit}: CreateRuleGroup calls"
        );
        assert_eq!(
            client.1.len(),
            2,
            "concurrency limit = {concurrency_limit}: DeleteRuleGroup calls"
        );

        for (namespace, group) in [
            ("namespace-1", &group1),
            ("namespace-2", &group2),
            ("namespace-3", &group3),
            ("namespace-4", &group4),
        ] {
            assert!(
                client
                    .0
                    .iter()
                    .any(|(actual_namespace, actual_group)| {
                        actual_namespace == namespace && actual_group == group
                    }),
                "concurrency limit = {concurrency_limit}: CreateRuleGroup not called with {namespace}, {group:?}"
            );
        }

        for (namespace, group) in [("namespace-5", "group-5"), ("namespace-6", "group-6")] {
            assert!(
                client
                    .1
                    .iter()
                    .any(|(actual_namespace, actual_group)| {
                        actual_namespace == namespace && actual_group == group
                    }),
                "concurrency limit = {concurrency_limit}: DeleteRuleGroup not called with {namespace}, {group}"
            );
        }
    }
}

fn parse_rule_file(rules: &[Rule]) -> (tempfile::TempDir, Vec<RuleNamespace>) {
    let dir = tempfile::tempdir().unwrap_or_else(|err| panic!("create temp dir: {err}"));
    let file = dir.path().join("rules.yaml");
    let namespace = RuleNamespace {
        namespace: "test".to_string(),
        groups: vec![RuleGroup {
            name: "rulegroup".to_string(),
            rules: rules.to_vec(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let yaml =
        serde_yaml::to_string(&namespace).unwrap_or_else(|err| panic!("encode rule file: {err}"));
    std::fs::write(&file, yaml).unwrap_or_else(|err| panic!("write rule file: {err}"));

    let path = file.to_string_lossy().into_owned();
    let namespaces = parse_files(MIMIR_BACKEND, &[path])
        .unwrap_or_else(|err| panic!("parse rule file: {err}"))
        .into_values()
        .collect();
    (dir, namespaces)
}

// Upstream: pkg/mimirtool/commands/rules_test.go::TestRuleCommand_checkRules
#[allow(non_snake_case)]
#[test]
fn TestRuleCommand_checkRules() {
    let rule = |record: &str, expr: &str| Rule {
        record: record.to_string(),
        expr: expr.to_string(),
        ..Default::default()
    };
    let completely_bad_rule_name = rule("up", "up==1");
    let strictly_bad_rule_name = rule("up:onecolonmissing", "up==1");
    let valid_rule_1 = rule("rule:up:nothing", "up==1");
    let valid_rule_2 = rule("rule:down:nothing", "up==0");

    let cases = [
        (
            "completely bad rule name, not strict fails too",
            vec![
                valid_rule_1.clone(),
                completely_bad_rule_name,
                valid_rule_2.clone(),
            ],
            false,
            true,
        ),
        (
            "strictly bad rule name, strict",
            vec![
                valid_rule_1.clone(),
                strictly_bad_rule_name.clone(),
                valid_rule_2.clone(),
            ],
            true,
            true,
        ),
        (
            "strictly bad rule name, not strict",
            vec![
                valid_rule_1.clone(),
                strictly_bad_rule_name,
                valid_rule_2.clone(),
            ],
            false,
            false,
        ),
        (
            "no duplicates, strict",
            vec![valid_rule_1.clone(), valid_rule_2],
            true,
            false,
        ),
        (
            "with duplicates, not strict",
            vec![valid_rule_1.clone(), valid_rule_1.clone()],
            false,
            false,
        ),
        (
            "with duplicates, strict",
            vec![valid_rule_1.clone(), valid_rule_1],
            true,
            true,
        ),
    ];

    for (name, rules, strict, should_fail) in cases {
        let (_dir, namespaces) = parse_rule_file(&rules);
        let result = check_rules(&namespaces, strict);
        assert_eq!(result.is_err(), should_fail, "{name}: {result:?}");
    }
}
