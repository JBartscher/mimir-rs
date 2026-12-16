#![allow(clippy::unwrap_used)]
//! Regression tests for the mimirtool rules conformance hunt (P0-2, P1-1, P1-3, P1-4, P1-5,
//! P2-4, P2-7). Upstream: pkg/mimirtool/rules/parser.go, rules.go, model/rulefmt/rulefmt.go.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use mimirtool::printer::{render_comparison_result, Printer};
use mimirtool::rules::compare::{
    execute_namespace_changes, NamespaceChange, NamespaceState, RuleChangeClient, UpdatedRuleGroup,
};
use mimirtool::rules::parser::{parse_bytes, RuleNamespace};
use mimirtool::rules::rules::{aggregate_by_with, ApplyTo};
use mimirtool::rules::rwrulefmt::{marshal_rule_group, Rule, RuleGroup};

fn parse_err(yaml: &str) -> String {
    parse_bytes(yaml.as_bytes()).expect_err(yaml)
}

#[test]
fn rule_validation_rejects_what_rulefmt_rejects() {
    let cases = [
        (
            "groups:\n  - name: g\n    rules:\n      - record: foo\n        alert: bar\n        expr: up\n",
            "4:17: 5:16: group \"g\", rule 0, \"bar\": only one of 'record' and 'alert' must be set",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - expr: up\n",
            "0:0: 0:0: group \"g\", rule 0, \"\": one of 'record' or 'alert' must be set",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n",
            "0:0: group \"g\", rule 0, \"A\": field 'expr' must be set in rule",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - record: \"1bad\"\n        expr: up\n",
            "4:17: group \"g\", rule 0, \"1bad\": invalid recording rule name: 1bad",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - record: a:b\n        expr: up\n        for: 5m\n",
            "4:17: group \"g\", rule 0, \"a:b\": invalid field 'for' in recording rule",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - record: a:b\n        expr: up\n        keep_firing_for: 5m\n",
            "4:17: group \"g\", rule 0, \"a:b\": invalid field 'keep_firing_for' in recording rule",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - record: a:b\n        expr: up\n        annotations:\n          x: y\n",
            "4:17: group \"g\", rule 0, \"a:b\": invalid field 'annotations' in recording rule",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - record: a:b\n        expr: up\n        metadata:\n          type: bogus\n",
            "7:17: group \"g\", rule 0, \"a:b\": invalid metric type \"bogus\" in recording rule",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n        expr: up\n        metadata:\n          type: gauge\n",
            "7:11: group \"g\", rule 0, \"A\": invalid field 'metadata' in alerting rule",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n        expr: up\n        labels:\n          a-b: x\n",
            "group \"g\", rule 0, \"A\": invalid label name: a-b",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n        expr: up\n        labels:\n          __name__: x\n",
            "group \"g\", rule 0, \"A\": invalid label name: __name__",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n        expr: up\n        annotations:\n          a.b: x\n",
            "group \"g\", rule 0, \"A\": invalid annotation name: a.b",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n        expr: up\n        annotations:\n          summary: \"{{ .Labels\"\n",
            "group \"g\", rule 0, \"A\": annotation \"summary\": template: __alert_A:1: unclosed action",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n        expr: up\n        labels:\n          sev: \"{{ nope $value }}\"\n",
            "group \"g\", rule 0, \"A\": label \"sev\": template: __alert_A:1: function \"nope\" not defined",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n        expr: up\n      - alert: B\n        expr: up\n        for: 30\n",
            "not a valid duration string: \"30\"",
        ),
        (
            "groups:\n  - name: g\n    interval: 1s1h\n    rules: []\n",
            "not a valid duration string: \"1s1h\"",
        ),
        (
            "groups:\n  - name: g\n    rules:\n      - alert: A\n        expr: up\n        for: 5x\n",
            "unknown unit \"x\" in duration \"5x\"",
        ),
        (
            "groups:\n  - name: g\n    rules: []\n  - name: g\n    rules: []\n",
            "group name: \"g\" is repeated in the same namespace",
        ),
        (
            "groups:\n  - name: ok\n    rules:\n      - alert: A\n        expr: up\n---\ngroups:\n  - name: g\n    rules:\n      - record: x\n        alert: y\n        expr: up\n",
            "10:17: 11:16: group \"g\", rule 0, \"y\": only one of 'record' and 'alert' must be set",
        ),
    ];
    for (yaml, want) in cases {
        assert_eq!(parse_err(yaml), want, "{yaml}");
    }
}

#[test]
fn valid_rules_still_parse() {
    let yaml = "groups:\n  - name: g\n    interval: 1d\n    rules:\n      - alert: HighErrors\n        expr: rate(errors_total[5m]) > 1\n        for: 1w\n        keep_firing_for: ~\n        labels:\n          severity: page\n        annotations:\n          summary: \"{{ $labels.instance }} has {{ $value | humanizePercentage }} errors\"\n          runbook: \"{{ template \\\"x\\\" . }}{{ range $k, $v := $labels }}{{ $k }}={{ $v }}{{ end }}\"\n      - record: job:up:sum\n        expr: sum by (job) (up)\n        metadata:\n          type: gauge\n";
    let namespaces = parse_bytes(yaml.as_bytes()).unwrap();
    assert_eq!(namespaces[0].groups[0].interval, 86_400_000);
    assert_eq!(namespaces[0].groups[0].rules[0].r#for, 604_800_000);
}

#[test]
fn rules_check_exits_non_zero_on_invalid_rules() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("bad.yaml");
    std::fs::write(
        &file,
        "groups:\n  - name: g\n    rules:\n      - record: foo\n        alert: bar\n        expr: up\n",
    )
    .unwrap();
    for command in ["check", "lint"] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_mimirtool"))
            .args(["rules", command, file.to_str().unwrap()])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{command}: {stderr}");
        assert!(
            stderr.contains("msg=\"unable to parse rules file\""),
            "{command}: {stderr}"
        );
        assert!(
            stderr.contains("only one of 'record' and 'alert' must be set"),
            "{command}: {stderr}"
        );
        assert!(
            stderr.contains("unable to parse rules files: file read error"),
            "{command}: {stderr}"
        );
    }
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "groups:\n  - name: g\n    rules:\n      - record: foo\n        alert: bar\n        expr: up\n"
    );
}

fn group_yaml_keys(yaml: &str) -> Vec<String> {
    yaml.lines()
        .filter(|line| !line.starts_with(' ') && line.contains(':'))
        .map(|line| line.split(':').next().unwrap().to_string())
        .collect()
}

#[test]
fn rule_group_marshals_in_go_field_order_with_go_durations() {
    let mut labels = indexmap::IndexMap::new();
    labels.insert("team".to_string(), "t".to_string());
    let mut rule_labels = indexmap::IndexMap::new();
    rule_labels.insert("a10".to_string(), "x".to_string());
    rule_labels.insert("a2".to_string(), "z".to_string());
    let group = RuleGroup {
        name: "g".to_string(),
        interval: 86_400_000,
        query_offset: Some(120_000),
        evaluation_delay: Some(60_000),
        limit: 5,
        labels: Some(labels),
        source_tenants: vec!["a".to_string()],
        rules: vec![Rule {
            alert: "A".to_string(),
            expr: "up".to_string(),
            r#for: 604_800_000,
            keep_firing_for: 90 * 86_400_000,
            labels: Some(rule_labels),
            annotations: Some(indexmap::IndexMap::new()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let yaml = marshal_rule_group(&group).unwrap();
    assert_eq!(
        group_yaml_keys(&yaml),
        [
            "name",
            "interval",
            "evaluation_delay",
            "query_offset",
            "limit",
            "rules",
            "labels",
            "source_tenants"
        ],
        "{yaml}"
    );
    assert!(yaml.contains("interval: 1d\n"), "{yaml}");
    assert!(yaml.contains("for: 1w\n"), "{yaml}");
    assert!(yaml.contains("keep_firing_for: 90d\n"), "{yaml}");
    assert!(!yaml.contains("annotations"), "{yaml}");
    let a2 = yaml.find("a2: z").expect(&yaml);
    let a10 = yaml.find("a10: x").unwrap();
    assert!(a2 < a10, "yaml.v3 natural key order: {yaml}");
}

#[test]
fn verbose_diff_keeps_trailing_split_line() {
    let group = RuleGroup {
        name: "g".to_string(),
        ..Default::default()
    };
    let changes = vec![NamespaceChange {
        namespace: "ns".to_string(),
        state: NamespaceState::Updated,
        groups_updated: vec![UpdatedRuleGroup {
            new: group.clone(),
            original: group,
        }],
        ..Default::default()
    }];
    let out = render_comparison_result(&Printer::new(true, false, false), &changes, true);
    assert_eq!(
        out,
        "Changes are indicated with the following symbols:\n  ~ updated\n\nThe following changes will be made if the provided rule set is synced:\n~ Namespace: ns\n  ~ Group: g\n+ name: g\n+ rules: []\n+ \n- name: g\n- rules: []\n- \n\nDiff Summary: 0 Groups Created, 1 Groups Updated, 0 Groups Deleted\n"
    );
}

struct CountingClient {
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    calls: Mutex<Vec<String>>,
    fail_on: Option<String>,
}

impl CountingClient {
    fn new(fail_on: Option<&str>) -> Self {
        Self {
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            calls: Mutex::new(Vec::new()),
            fail_on: fail_on.map(str::to_string),
        }
    }

    fn call(&self, group: &str) -> Result<(), String> {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(30));
        self.calls.lock().unwrap().push(group.to_string());
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        if self.fail_on.as_deref() == Some(group) {
            return Err(format!("failed {group}"));
        }
        Ok(())
    }
}

impl RuleChangeClient for CountingClient {
    fn create_rule_group(&self, _namespace: &str, group: &RuleGroup) -> Result<(), String> {
        self.call(&group.name)
    }

    fn delete_rule_group(&self, _namespace: &str, group: &str) -> Result<(), String> {
        self.call(group)
    }
}

fn created_changes(count: usize) -> Vec<NamespaceChange> {
    vec![NamespaceChange {
        namespace: "ns".to_string(),
        state: NamespaceState::Created,
        groups_created: (0..count)
            .map(|i| RuleGroup {
                name: format!("g{i}"),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }]
}

#[test]
fn sync_honours_concurrency_and_stops_on_first_error() {
    let client = CountingClient::new(None);
    execute_namespace_changes(&client, &created_changes(9), 3).unwrap();
    assert_eq!(client.calls.lock().unwrap().len(), 9);
    assert_eq!(client.max_in_flight.load(Ordering::SeqCst), 3);

    let client = CountingClient::new(None);
    execute_namespace_changes(&client, &created_changes(4), 8).unwrap();
    assert_eq!(client.max_in_flight.load(Ordering::SeqCst), 4);

    let client = CountingClient::new(Some("g0"));
    let err = execute_namespace_changes(&client, &created_changes(5), 1).unwrap_err();
    assert_eq!(err, "failed g0");
    assert_eq!(*client.calls.lock().unwrap(), ["g0"]);
}

#[test]
fn prepare_skips_excluded_groups_without_counting_modifications() {
    let rule = |expr: &str| Rule {
        record: "a:b".to_string(),
        expr: expr.to_string(),
        ..Default::default()
    };
    let mut namespace = RuleNamespace {
        groups: vec![
            RuleGroup {
                name: "excluded".to_string(),
                rules: vec![rule("sum(up)"), rule("not valid ((")],
                ..Default::default()
            },
            RuleGroup {
                name: "included".to_string(),
                rules: vec![rule("sum(up)")],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let apply_to = |group: &RuleGroup, _: &Rule| group.name != "excluded";
    let apply_to: ApplyTo<'_> = &apply_to;
    let (count, modified) = aggregate_by_with(
        &mut namespace,
        "cluster",
        Some(apply_to),
        &mimirtool::util::create_promql_parser(false),
        &mimirtool::log::Logger::default(),
    )
    .unwrap();
    assert_eq!((count, modified), (3, 1));
    assert_eq!(namespace.groups[0].rules[0].expr, "sum(up)");
    assert_eq!(namespace.groups[1].rules[0].expr, "sum by (cluster) (up)");
}
