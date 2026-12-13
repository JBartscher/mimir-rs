use std::collections::BTreeSet;

use mimir_tsdb::labels::{Label, Labels};
use mimir_tsdb::matcher::LabelMatcher;

use crate::tenantfederation::{filter_values_by_matchers, has_id_matcher, RETAIN_EXISTING_PREFIX};

/// Set a label while preserving an existing value under the original_ prefix.
/// The preservation is deliberately not recursive.
pub fn set_labels_retain_existing(src: &Labels, additional_labels: &[Label]) -> Labels {
    let mut current: Vec<(String, String)> = src
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();

    for additional in additional_labels {
        let old_value = current
            .iter()
            .find(|(name, _)| name == &additional.name)
            .map(|(_, value)| value.clone());
        if let Some(old_value) = old_value {
            if !old_value.is_empty() {
                upsert(
                    &mut current,
                    &format!("{RETAIN_EXISTING_PREFIX}{}", additional.name),
                    old_value,
                );
            }
        }
        upsert(&mut current, &additional.name, additional.value.clone());
    }

    current.sort_by(|a, b| a.0.cmp(&b.0));
    Labels::from_pairs(
        current
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str())),
    )
}

fn upsert(labels: &mut Vec<(String, String)>, name: &str, value: String) {
    match labels.iter_mut().find(|(existing, _)| existing == name) {
        Some((_, existing)) => *existing = value,
        None => labels.push((name.to_string(), value)),
    }
}

pub(crate) fn rewrite_label_name(name: &str) -> String {
    name.trim_matches('_').to_string()
}

pub(crate) fn labels_to_string(labels: &[Label]) -> String {
    labels
        .iter()
        .map(|label| format!("{} {}", rewrite_label_name(&label.name), label.value))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Returns the tenants a federated metadata fetch must cover: the union over
/// OR-ed selector sets of the tenants each set scopes to. A set without an
/// id-label matcher matches every tenant, so it widens the result to all IDs.
pub fn metadata_tenant_jobs(
    id_label_name: &str,
    ids: &[String],
    matcher_sets: &[Vec<LabelMatcher>],
) -> Vec<String> {
    if matcher_sets.is_empty() {
        return ids.to_vec();
    }

    let mut seen = BTreeSet::new();
    let mut jobs = Vec::new();
    for set in matcher_sets {
        if !has_id_matcher(id_label_name, set) {
            return ids.to_vec();
        }
        let (matched, _) = filter_values_by_matchers(id_label_name, ids, set);
        for id in ids {
            if matched.contains(id) && seen.insert(id.clone()) {
                jobs.push(id.clone());
            }
        }
    }
    jobs
}
