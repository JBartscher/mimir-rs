//! Ported from github.com/grafana/mimir/pkg/ruler/rulespb/compat_test.go.

use crate::model::{format_rule_group, parse_rule_group};
use crate::rulespb::compat::{from_proto, to_proto};
use mimir_proto::rulespb::RuleGroupDesc;

// Upstream: pkg/ruler/rulespb/compat_test.go::TestProtoConversionShouldBeIdempotent
#[test]
fn test_proto_conversion_should_be_idempotent() {
    let inputs = [
        "name: testrules
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
        "name: testrules
evaluation_delay: 3m
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
        "name: testrules
query_offset: 2m
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
        "name: testrules
evaluation_delay: 3m
source_tenants: [a, b]
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
        "name: testrules
query_offset: 2m
source_tenants: [a, b]
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
        "name: testrules
evaluation_delay: 3m
query_offset: 2m
source_tenants: [a, b]
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
        "name: testrules
evaluation_delay: 3m
align_evaluation_time_on_interval: true
source_tenants: [a, b]
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
    ];
    for input in inputs {
        let parsed = parse_rule_group(input).unwrap().group;
        let desc = to_proto("user", "namespace", &parsed);
        let mut roundtrip = from_proto(&desc);
        assert_eq!(roundtrip.user, "user");
        assert_eq!(roundtrip.namespace, "namespace");
        roundtrip.user.clear();
        roundtrip.namespace.clear();
        assert_eq!(
            parse_rule_group(&format_rule_group(&roundtrip))
                .unwrap()
                .group,
            roundtrip
        );
    }
}

// Upstream: pkg/ruler/rulespb/compat_test.go::TestToProto
#[test]
fn test_to_proto() {
    let parsed = parse_rule_group(
        "name: group
interval: 1m
labels:
  groupKey: groupValue
rules:
- record: r
  expr: up
  labels:
    recordKey: recordValue
- alert: a
  expr: up > 0
  for: 1m
  labels:
    alertKey: alertValue
  annotations:
    summary: hello
",
    )
    .unwrap()
    .group;
    let desc = to_proto("user-1", "namespace", &parsed);
    assert_eq!(desc.user, "user-1");
    assert_eq!(desc.namespace, "namespace");
    assert_eq!(desc.interval.0, 60_000_000_000);
    assert_eq!(desc.labels.len(), 1);
    assert_eq!(desc.rules.len(), 2);
    assert_eq!(desc.rules[0].labels[0].name, "recordKey");
    assert_eq!(desc.rules[1].annotations[0].value, "hello");
    let mut back = from_proto(&desc);
    back.user.clear();
    back.namespace.clear();
    assert_eq!(back, parsed);
}

// Upstream: pkg/ruler/rulespb/compat_test.go::TestFromProto
#[test]
fn test_from_proto() {
    let mut desc = RuleGroupDesc {
        name: "group".into(),
        namespace: "namespace".into(),
        user: "user-1".into(),
        interval: mimir_proto::well_known::GoDuration(60_000_000_000),
        ..Default::default()
    };
    desc.labels.push(mimir_proto::compat::LabelAdapter {
        name: "groupKey".into(),
        value: "groupValue".into(),
    });
    let formatted = from_proto(&desc);
    assert_eq!(formatted.name, "group");
    assert_eq!(formatted.labels[0].name, "groupKey");
    assert_eq!(formatted.labels[0].value, "groupValue");
    assert_eq!(to_proto("user-1", "namespace", &formatted), desc);
}

// Upstream: pkg/ruler/rulespb/compat_test.go::TestFromProto_ZeroEvaluationDelayOrQueryOffsetIsIgnored
#[test]
fn test_from_proto_zero_evaluation_delay_or_query_offset_is_ignored() {
    for input in [
        "name: testrules
evaluation_delay: 0s
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
        "name: testrules
query_offset: 0s
rules:
- record: test_metric:sum:rate1m
  expr: sum(rate(test_metric[1m]))
",
    ] {
        let parsed = parse_rule_group(input).unwrap().group;
        let desc = to_proto("user", "namespace", &parsed);
        assert_eq!(desc.evaluation_delay.0, 0);
        assert_eq!(desc.query_offset.0, 0);
        let formatted = from_proto(&desc);
        assert_eq!(formatted.evaluation_delay_nanos, 0);
        assert_eq!(formatted.query_offset_nanos, 0);
    }
}
