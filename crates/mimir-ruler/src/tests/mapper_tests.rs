//! Ported from github.com/grafana/mimir/pkg/ruler/mapper_test.go.

use crate::mapper::{clean_rule_group_exprs, path_unescape, RuleMapper};
use mimir_proto::rulespb::{FormattedRule, FormattedRuleGroup};

fn rule(name: &str) -> FormattedRule {
    FormattedRule {
        record: name.into(),
        expr: "up".into(),
        ..Default::default()
    }
}

fn group(name: &str, rules: Vec<FormattedRule>) -> FormattedRuleGroup {
    FormattedRuleGroup {
        name: name.into(),
        rules,
        ..Default::default()
    }
}

fn sample_groups() -> Vec<FormattedRuleGroup> {
    vec![
        group("rulegroup_one", vec![rule("example_rule")]),
        group("rulegroup_two", vec![rule("example_rule")]),
    ]
}

fn temp_mapper() -> (tempfile::TempDir, RuleMapper) {
    let dir = tempfile::tempdir().unwrap();
    let mapper = RuleMapper::new(dir.path().join("rules"));
    (dir, mapper)
}

// Upstream: pkg/ruler/mapper_test.go::Test_mapper_MapRules
#[test]
fn test_mapper_map_rules() {
    let (_dir, mapper) = temp_mapper();
    let mut groups = sample_groups();
    for group in &mut groups {
        group.namespace = "file /one".into();
    }

    let (updated, files) = mapper.map_rules("user1", &groups).unwrap();
    assert!(updated);
    assert_eq!(files.len(), 1);
    assert!(files[0].ends_with("user1/file%20%2Fone"));
    assert!(std::path::Path::new(&files[0]).is_file());

    let mut reversed = groups.clone();
    reversed.reverse();
    let (updated_reordered, files) = mapper.map_rules("user1", &reversed).unwrap();
    assert!(!updated_reordered);
    assert_eq!(files.len(), 1);
    let content = std::fs::read_to_string(&files[0]).unwrap();
    assert!(content.contains("rulegroup_one"));
    assert!(content.contains("rulegroup_two"));

    let mut changed = groups.clone();
    let mut extra = group("rulegroup_three", vec![rule("example_rule")]);
    extra.namespace = "file /one".into();
    changed.push(extra);
    let (updated, files) = mapper.map_rules("user1", &changed).unwrap();
    assert!(updated);
    assert_eq!(files.len(), 1);
    assert!(std::path::Path::new(&files[0]).is_file());
    assert!(std::fs::read_to_string(&files[0])
        .unwrap()
        .contains("rulegroup_three"));
}

// Upstream: pkg/ruler/mapper_test.go::Test_mapper_MapRulesMultipleFiles
#[test]
fn test_mapper_map_rules_multiple_files() {
    let (_dir, mapper) = temp_mapper();
    let mut first = sample_groups();
    first[0].namespace = "file /one".into();
    first[1].namespace = "file /one".into();
    let (updated, files) = mapper.map_rules("user1", &first).unwrap();
    assert!(updated && files.len() == 1);
    assert!(std::fs::read_to_string(&files[0])
        .unwrap()
        .contains("rulegroup_two"));

    let mut other = group("rulegroup_three", vec![rule("example_rule")]);
    other.namespace = "file /two".into();
    let mut both = first.clone();
    both.push(other);
    let (updated, files) = mapper.map_rules("user1", &both).unwrap();
    assert!(updated && files.len() == 2);
    assert!(files.iter().any(|f| f.contains("file%20%2Fone")));
    assert!(files.iter().any(|f| f.contains("file%20%2Ftwo")));

    let mut changed = both.clone();
    changed[2].rules[0].expr = "changed".into();
    assert!(mapper.map_rules("user1", &changed).unwrap().0);

    let (updated, files) = mapper.map_rules("user1", &first).unwrap();
    assert!(updated && files.len() == 1);
    assert!(!mapper.path.join("user1").join("file%20%2Ftwo").exists());
    assert!(std::path::Path::new(&files[0]).is_file());
}

// Upstream: pkg/ruler/mapper_test.go::Test_mapper_MapRulesMultipleTenants
#[test]
fn test_mapper_map_rules_multiple_tenants() {
    let (_dir, mapper) = temp_mapper();
    let mut groups = sample_groups();
    groups[0].namespace = "file /one".into();
    groups[1].namespace = "file /one".into();
    let (updated, files) = mapper.map_rules("user1", &groups).unwrap();
    assert!(updated && files[0].contains("user1"));
    let (updated, files) = mapper.map_rules("user2", &groups).unwrap();
    assert!(updated && files[0].contains("user2"));

    let mut second_user = groups.clone();
    let mut other = group("rulegroup_three", vec![rule("example_rule")]);
    other.namespace = "file /two".into();
    second_user.push(other);
    assert!(mapper.map_rules("user2", &second_user).unwrap().0);
    let (updated, _) = mapper.map_rules("user1", &groups).unwrap();
    assert!(!updated);

    let (updated, files) = mapper.map_rules("user1", &[]).unwrap();
    assert!(updated && files.is_empty());
    assert!(!mapper.path.join("user1").join("file%20%2Fone").exists());
    assert!(mapper.path.join("user2").join("file%20%2Fone").exists());
    assert!(mapper.map_rules("user1", &groups).unwrap().0);
}

// Upstream: pkg/ruler/mapper_test.go::Test_mapper_MapRulesSpecialCharNamespace
#[test]
fn test_mapper_map_rules_special_char_namespace() {
    let (_dir, mapper) = temp_mapper();
    let namespace = "+A_/ReallyStrange<>NAME:SPACE/?";
    let mut groups = vec![group("rulegroup_one", vec![rule("example_rule")])];
    groups[0].namespace = namespace.into();
    let (updated, files) = mapper.map_rules("user1", &groups).unwrap();
    assert!(updated && files.len() == 1);
    assert_eq!(
        files[0],
        mapper
            .path
            .join("user1")
            .join(crate::mapper::path_escape(namespace))
            .to_string_lossy()
    );
    assert!(std::path::Path::new(&files[0]).is_file());
    assert_eq!(
        path_unescape(&crate::mapper::path_escape(namespace)).unwrap(),
        namespace
    );
    let (updated, files) = mapper.map_rules("user1", &[]).unwrap();
    assert!(updated && files.is_empty());
    assert!(!std::path::Path::new(&mapper.path)
        .join("user1")
        .join(crate::mapper::path_escape(namespace))
        .exists());
}

// Upstream: pkg/ruler/mapper_test.go::Test_mapper_users
#[test]
fn test_mapper_users() {
    let (dir, mapper) = temp_mapper();
    assert!(mapper.users().unwrap().is_empty());
    let mut groups = sample_groups();
    groups[0].namespace = "file /one".into();
    groups[1].namespace = "file /one".into();
    mapper.map_rules("user1", &groups).unwrap();
    assert_eq!(mapper.users().unwrap(), vec!["user1"]);
    mapper.map_rules("user2", &groups).unwrap();
    assert_eq!(mapper.users().unwrap(), vec!["user1", "user2"]);
    mapper.map_rules("user1", &[]).unwrap();
    assert_eq!(mapper.users().unwrap(), vec!["user1", "user2"]);
    mapper.cleanup();
    assert!(mapper.users().unwrap().is_empty());
    drop(dir);
}

// Upstream: pkg/ruler/mapper_test.go::Test_mapper_ExprWithLeadingNewlines
#[test]
fn test_mapper_expr_with_leading_newlines() {
    let (_dir, mapper) = temp_mapper();
    let mut groups = vec![group(
        "test_group",
        vec![FormattedRule {
            record: "test_rule".into(),
            expr: "

# comment
up > 0
"
            .into(),
            ..Default::default()
        }],
    )];
    groups[0].namespace = "rules.yaml".into();
    let (updated, files) = mapper.map_rules("user1", &groups).unwrap();
    assert!(updated && files.len() == 1);
    let content = std::fs::read_to_string(&files[0]).unwrap();
    assert!(content.contains("test_group"));
    assert!(content.contains("up > 0"));
    assert!(content.contains("# comment"));
}

// Upstream: pkg/ruler/mapper_test.go::Test_cleanRuleGroupExprs
#[test]
fn test_clean_rule_group_exprs() {
    let groups = vec![group(
        "group1",
        vec![
            FormattedRule {
                record: "r1".into(),
                expr: "

  up > 0
"
                .into(),
                ..Default::default()
            },
            FormattedRule {
                record: "r2".into(),
                expr: "rate(foo[5m])".into(),
                ..Default::default()
            },
        ],
    )];
    let cleaned = clean_rule_group_exprs(&groups);
    assert_eq!(cleaned[0].rules[0].expr, "up > 0");
    assert_eq!(cleaned[0].rules[1].expr, "rate(foo[5m])");
    assert_eq!(
        groups[0].rules[0].expr,
        "

  up > 0
"
    );
}

// Upstream: pkg/ruler/mapper_test.go::Test_FSLoader_LoadRules
#[test]
fn test_fs_loader_load_rules() {
    let (_dir, mapper) = temp_mapper();
    let mut one = sample_groups();
    one[0].namespace = "file /one".into();
    one[1].namespace = "file /one".into();
    let mut other_group = group("rulegroup_one", vec![rule("other_rule")]);
    other_group.namespace = "file /two".into();
    let mut both = one.clone();
    both.push(other_group);
    let (_updated, files) = mapper.map_rules("user1", &both).unwrap();
    assert_eq!(files.len(), 2);
    let one_file = files.iter().find(|f| f.contains("file%20%2Fone")).unwrap();
    let two_file = files.iter().find(|f| f.contains("file%20%2Ftwo")).unwrap();
    assert!(std::path::Path::new(one_file).is_file());
    assert!(std::path::Path::new(two_file).is_file());
    let one_content = std::fs::read_to_string(one_file).unwrap();
    let two_content = std::fs::read_to_string(two_file).unwrap();
    assert!(one_content.contains("rulegroup_one"));
    assert!(one_content.contains("rulegroup_two"));
    assert!(two_content.contains("rulegroup_one"));
    assert!(two_content.contains("other_rule"));
}
