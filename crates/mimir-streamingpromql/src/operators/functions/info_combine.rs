//! Info-function metadata combination helpers.
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/info.go.

use std::collections::{HashMap, HashSet};

use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};
use mimir_tsdb::matcher::{LabelMatcher, MatchType as PromMatchType};

use super::info_group::{LabelSetsHashId, IDENTIFYING_LABELS};
use crate::types::data::SeriesMetadata;
use crate::types::operator::{Matcher, Matchers};

pub fn filter_info_inner_matchers(
    matchers: &[Matcher],
    data_label_matchers: &[Matcher],
) -> Matchers {
    let mut names: HashSet<String> = HashSet::new();
    for matcher in data_label_matchers {
        if matcher.name != METRIC_NAME {
            names.insert(matcher.name.clone());
        }
    }
    if names.is_empty() {
        return Vec::new();
    }
    matchers
        .iter()
        .filter(|m| !names.contains(&m.name))
        .cloned()
        .collect()
}

pub fn has_any_identifying_label(labels: &Labels) -> bool {
    IDENTIFYING_LABELS.iter().any(|name| labels.has(name))
}

pub fn signature_key(labels: &Labels, buf: &mut Vec<u8>) -> Vec<u8> {
    labels.bytes_with_labels(buf, IDENTIFYING_LABELS);
    buf.clone()
}

pub fn generate_info_matchers(
    inner_metadata: &[SeriesMetadata],
    ignore_series: &HashSet<usize>,
) -> (Matchers, bool) {
    let total = inner_metadata.len().saturating_sub(ignore_series.len());
    if total == 0 {
        return (Vec::new(), true);
    }
    let mut matchers = Vec::new();
    for label_name in IDENTIFYING_LABELS {
        let mut values: Vec<String> = Vec::new();
        let mut present = 0usize;
        for (i, metadata) in inner_metadata.iter().enumerate() {
            if ignore_series.contains(&i) {
                continue;
            }
            let value = metadata.labels.get(label_name);
            if !value.is_empty() {
                if !values.iter().any(|v| v == value) {
                    values.push(value.to_string());
                }
                present += 1;
            }
        }
        if values.is_empty() {
            continue;
        }
        let mixed = present < total;
        if values.len() == 1 && !mixed {
            matchers.push(Matcher::new(
                PromMatchType::Equal,
                *label_name,
                values[0].clone(),
            ));
            continue;
        }
        let mut alternatives: Vec<String> = values.iter().map(|v| regex::escape(v)).collect();
        if mixed {
            alternatives.push(String::new());
        }
        matchers.push(Matcher::new(
            PromMatchType::RegexMatch,
            *label_name,
            format!("({})", alternatives.join("|")),
        ));
    }
    if matchers.is_empty() {
        (Vec::new(), true)
    } else {
        (matchers, false)
    }
}

pub fn effective_info_name_matchers(matchers: &[LabelMatcher]) -> Vec<LabelMatcher> {
    if matchers.iter().any(|m| {
        matches!(
            m.match_type,
            PromMatchType::Equal | PromMatchType::RegexMatch
        )
    }) {
        return matchers.to_vec();
    }
    let mut result = Vec::new();
    if let Ok(m) = LabelMatcher::new(
        PromMatchType::RegexMatch,
        METRIC_NAME.to_string(),
        ".+_info".to_string(),
    ) {
        result.push(m);
    }
    result.extend_from_slice(matchers);
    result
}

pub fn synthetic_info_name_matcher(selector_matchers: &[Matcher]) -> Option<Matcher> {
    let mut has_positive = false;
    let mut has_negative = false;
    for m in selector_matchers {
        if m.name != METRIC_NAME {
            continue;
        }
        if matches!(
            m.match_type,
            PromMatchType::Equal | PromMatchType::RegexMatch
        ) {
            has_positive = true;
            break;
        }
        has_negative = true;
    }
    if !has_positive && has_negative {
        return Some(Matcher::new(
            PromMatchType::RegexMatch,
            METRIC_NAME,
            ".+_info",
        ));
    }
    None
}

pub fn matchers_match(matchers: &[LabelMatcher], value: &str) -> bool {
    matchers.iter().all(|m| m.matches(value))
}

pub fn combine_labels(
    builder: &mut LabelsBuilder,
    inner: &SeriesMetadata,
    label_sets: &[Labels],
    data_label_matchers: &HashMap<String, Vec<LabelMatcher>>,
) -> Result<Option<Labels>, crate::types::operator::Error> {
    builder.reset(inner.labels.clone());
    let mut saved: HashSet<String> = HashSet::new();
    for info_labels in label_sets {
        for (name, value) in info_labels.iter() {
            if name == METRIC_NAME || inner.labels.has(name) {
                if name != METRIC_NAME {
                    saved.insert(name.to_string());
                }
                continue;
            }
            if !data_label_matchers.is_empty() && !data_label_matchers.contains_key(name) {
                continue;
            }
            let existing = builder.get(name);
            if !existing.is_empty() && existing != value {
                return Err(format!("conflicting label: {name}").into());
            }
            builder.set(name, value);
            saved.insert(name.to_string());
        }
    }
    for (name, matchers) in data_label_matchers {
        for matcher in matchers {
            if !saved.contains(name) && !matcher.matches("") {
                return Ok(None);
            }
        }
    }
    Ok(Some(builder.labels()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InfoOutputIndex {
    pub hash_id: LabelSetsHashId,
    pub index: usize,
}
