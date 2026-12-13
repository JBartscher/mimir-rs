//! Protobuf conversion between rulefmt rule groups and rulespb messages.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulespb/compat.go and
//! github.com/grafana/mimir/pkg/ruler/rulespb/custom.go.

use std::collections::BTreeMap;

use mimir_proto::compat::{
    from_label_adapters_to_labels, from_labels_to_label_adapters, PromLabel,
};
use mimir_proto::rulespb::{FormattedRule, FormattedRuleGroup, RuleDesc, RuleGroupDesc};

pub use mimir_proto::rulespb::{FormattedRule as Rule, FormattedRuleGroup as RuleGroup};

/// RuleGroupList contains a set of rule groups.
///
/// Ported from RuleGroupList in rulespb/custom.go.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleGroupList(pub Vec<RuleGroupDesc>);

impl RuleGroupList {
    /// Formatted returns the rule group list as a set of formatted rule groups
    /// mapped by namespace.
    pub fn formatted(&self) -> BTreeMap<String, Vec<FormattedRuleGroup>> {
        let mut rule_map: BTreeMap<String, Vec<FormattedRuleGroup>> = BTreeMap::new();
        for group in &self.0 {
            rule_map
                .entry(group.namespace.clone())
                .or_default()
                .push(from_proto(group));
        }
        rule_map
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, RuleGroupDesc> {
        self.0.iter()
    }
}

impl From<Vec<RuleGroupDesc>> for RuleGroupList {
    fn from(value: Vec<RuleGroupDesc>) -> Self {
        Self(value)
    }
}

impl From<RuleGroupList> for Vec<RuleGroupDesc> {
    fn from(value: RuleGroupList) -> Self {
        value.0
    }
}

impl IntoIterator for RuleGroupList {
    type Item = RuleGroupDesc;
    type IntoIter = std::vec::IntoIter<RuleGroupDesc>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a RuleGroupList {
    type Item = &'a RuleGroupDesc;
    type IntoIter = std::slice::Iter<'a, RuleGroupDesc>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

/// ToProto transforms a formatted prometheus rulegroup to a rule group protobuf.
/// This function does a 1:1 mapping between the two data models.
pub fn to_proto(user: &str, namespace: &str, group: &FormattedRuleGroup) -> RuleGroupDesc {
    let mut group = group.clone();
    group.user = user.to_string();
    group.namespace = namespace.to_string();
    formatted_rule_group_to_proto(&group)
}

fn formatted_rule_group_to_proto(group: &FormattedRuleGroup) -> RuleGroupDesc {
    // Preserve QueryOffset and EvaluationDelay as they've been set in input,
    // so converting back yields the same model.
    RuleGroupDesc {
        name: group.name.clone(),
        namespace: group.namespace.clone(),
        user: group.user.clone(),
        interval: mimir_proto::well_known::GoDuration(group.interval_nanos),
        rules: formatted_rules_to_proto(&group.rules),
        options: Vec::new(),
        source_tenants: group.source_tenants.clone(),
        evaluation_delay: mimir_proto::well_known::GoDuration(group.evaluation_delay_nanos),
        query_offset: mimir_proto::well_known::GoDuration(group.query_offset_nanos),
        align_evaluation_time_on_interval: group.align_evaluation_time_on_interval,
        labels: from_labels_to_label_adapters(&mimir_proto::compat::PromLabels {
            labels: group.labels.clone(),
        }),
        limit: group.limit,
    }
}

fn formatted_rules_to_proto(rules: &[FormattedRule]) -> Vec<RuleDesc> {
    rules
        .iter()
        .map(|rule| RuleDesc {
            expr: rule.expr.clone(),
            record: rule.record.clone(),
            alert: rule.alert.clone(),
            r#for: mimir_proto::well_known::GoDuration(rule.for_nanos),
            keep_firing_for: mimir_proto::well_known::GoDuration(rule.keep_firing_for_nanos),
            labels: from_labels_to_label_adapters(&mimir_proto::compat::PromLabels {
                labels: rule.labels.clone(),
            }),
            annotations: from_labels_to_label_adapters(&mimir_proto::compat::PromLabels {
                labels: rule.annotations.clone(),
            }),
        })
        .collect()
}

/// FromProto generates a rulefmt RuleGroup. This function does a 1:1 mapping
/// between the two data models.
pub fn from_proto(group: &RuleGroupDesc) -> FormattedRuleGroup {
    FormattedRuleGroup {
        name: group.name.clone(),
        namespace: group.namespace.clone(),
        user: group.user.clone(),
        interval_nanos: group.interval.0,
        // Zero evaluation delay / query offset means the field was unset.
        evaluation_delay_nanos: if group.evaluation_delay.0 > 0 {
            group.evaluation_delay.0
        } else {
            0
        },
        query_offset_nanos: if group.query_offset.0 > 0 {
            group.query_offset.0
        } else {
            0
        },
        align_evaluation_time_on_interval: group.align_evaluation_time_on_interval,
        source_tenants: group.source_tenants.clone(),
        labels: from_label_adapters_to_labels(&group.labels).labels,
        limit: group.limit,
        rules: group
            .rules
            .iter()
            .map(|rule| FormattedRule {
                expr: rule.expr.clone(),
                record: rule.record.clone(),
                alert: rule.alert.clone(),
                for_nanos: rule.r#for.0,
                keep_firing_for_nanos: rule.keep_firing_for.0,
                labels: from_label_adapters_to_labels(&rule.labels).labels,
                annotations: from_label_adapters_to_labels(&rule.annotations).labels,
            })
            .collect(),
    }
}

pub fn labels_to_map(labels: &[PromLabel]) -> BTreeMap<String, String> {
    labels
        .iter()
        .map(|label| (label.name.clone(), label.value.clone()))
        .collect()
}

pub fn labels_from_map(labels: &BTreeMap<String, String>) -> Vec<PromLabel> {
    labels
        .iter()
        .map(|(name, value)| PromLabel {
            name: name.clone(),
            value: value.clone(),
        })
        .collect()
}
