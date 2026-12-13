use std::collections::BTreeSet;

use mimir_tsdb::matcher::LabelMatcher;

use crate::tenantfederation::RETAIN_EXISTING_PREFIX;

/// Applies matchers to the federation ID label, returning the selected IDs and
/// the matchers that must be forwarded to the per-tenant queriers.
pub fn filter_values_by_matchers(
    id_label_name: &str,
    ids: &[String],
    matchers: &[LabelMatcher],
) -> (BTreeSet<String>, Vec<LabelMatcher>) {
    let mut matched: BTreeSet<String> = ids.iter().cloned().collect();
    let mut unrelated = Vec::with_capacity(matchers.len());
    let retained_name = format!("{RETAIN_EXISTING_PREFIX}{id_label_name}");

    for matcher in matchers {
        if matcher.name == id_label_name {
            matched.retain(|value| matcher.matches(value));
        } else if matcher.name == retained_name {
            if let Ok(rewritten) =
                LabelMatcher::new(matcher.match_type, id_label_name, &matcher.value)
            {
                unrelated.push(rewritten);
            }
        } else {
            unrelated.push(matcher.clone());
        }
    }
    (matched, unrelated)
}

pub fn has_id_matcher(id_label_name: &str, matchers: &[LabelMatcher]) -> bool {
    let retained_name = format!("{RETAIN_EXISTING_PREFIX}{id_label_name}");
    matchers
        .iter()
        .any(|m| m.name == id_label_name || m.name == retained_name)
}

pub fn tenant_jobs_for_search(
    id_label_name: &str,
    ids: &[String],
    matchers: &[LabelMatcher],
) -> (Vec<String>, Vec<LabelMatcher>) {
    if !has_id_matcher(id_label_name, matchers) {
        return (ids.to_vec(), matchers.to_vec());
    }
    let (matched, filtered) = filter_values_by_matchers(id_label_name, ids, matchers);
    (
        ids.iter()
            .filter(|id| matched.contains(*id))
            .cloned()
            .collect(),
        filtered,
    )
}
