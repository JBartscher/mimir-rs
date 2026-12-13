//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/label.go.

use std::sync::Arc;

use mimir_tsdb::labels::{LabelsBuilder, METRIC_NAME};

use crate::string_literal;

use super::common::SeriesMetadataFunction;
use crate::types::annotations::Error;
use crate::types::data::SeriesMetadata;
use crate::types::pool::LabelsMemoryAccounting;

fn valid_label_name(name: &str) -> bool {
    mimir_tsdb::labels::ValidationScheme::Utf8
        .is_valid_label_name_bytes(&string_literal::decode_value(name))
}

pub fn label_join_factory(
    dst: String,
    separator: String,
    src_labels: Vec<String>,
) -> Arc<SeriesMetadataFunction> {
    Arc::new(move |mut metadata, tracker, enable_delayed_name_removal| {
        if !valid_label_name(&dst) {
            return Err(format!(
                "invalid destination label name in label_join(): {}",
                display_string_value(&dst)
            )
            .into());
        }
        for src in &src_labels {
            if !valid_label_name(src) {
                return Err(format!(
                    "invalid source label name in label_join(): {}",
                    display_string_value(src)
                )
                .into());
            }
        }
        let mut builder = LabelsBuilder::new(mimir_tsdb::labels::Labels::empty());
        let mut sb = String::new();
        for m in &mut metadata {
            sb.clear();
            for (j, src) in src_labels.iter().enumerate() {
                if j > 0 {
                    sb.push_str(&separator);
                }
                sb.push_str(m.labels.get(src));
            }
            let old_labels = std::mem::take(&mut m.labels);
            tracker.decrease_memory_consumption_for_labels_compat(&old_labels);
            builder.reset(old_labels);
            builder.set(&dst, &sb);
            m.labels = builder.labels();
            tracker.increase_memory_consumption_for_labels_compat(&m.labels)?;
        }
        if enable_delayed_name_removal && dst == METRIC_NAME {
            for m in &mut metadata {
                m.drop_name = false;
            }
        }
        Ok(metadata)
    })
}

pub fn label_replace_factory(
    dst: String,
    replacement: String,
    src: String,
    regex_str: String,
) -> Arc<SeriesMetadataFunction> {
    Arc::new(move |mut metadata, tracker, enable_delayed_name_removal| {
        let translated = mimir_tsdb::go_regexp_syntax::translate_to_rust(&regex_str)
            .map_err(|_| format!("invalid regular expression in label_replace(): {regex_str}"))?;
        let anchored = format!(r"\A(?s:{})\z", translated.pattern);
        let regex = RegexCaptures::new(&anchored)
            .map_err(|_| format!("invalid regular expression in label_replace(): {regex_str}"))?;
        if !valid_label_name(&dst) {
            return Err(format!(
                "invalid destination label name in label_replace(): {}",
                display_string_value(&dst)
            )
            .into());
        }
        let mut builder = LabelsBuilder::new(mimir_tsdb::labels::Labels::empty());
        for m in &mut metadata {
            let src_val = m.labels.get(&src);
            if let Some(result) = regex.replace(src_val, &replacement) {
                let old_labels = std::mem::take(&mut m.labels);
                tracker.decrease_memory_consumption_for_labels_compat(&old_labels);
                builder.reset(old_labels);
                builder.set(&dst, &result);
                m.labels = builder.labels();
                tracker.increase_memory_consumption_for_labels_compat(&m.labels)?;
            }
        }
        if enable_delayed_name_removal && dst == METRIC_NAME {
            for m in &mut metadata {
                m.drop_name = false;
            }
        }
        Ok(metadata)
    })
}

fn display_string_value(value: &str) -> String {
    let bytes = string_literal::decode_value(value);
    match String::from_utf8(bytes.clone()) {
        Ok(valid) => valid,
        Err(_) => String::from_utf8_lossy(&bytes).into_owned(),
    }
}

struct RegexCaptures {
    regex: regex::Regex,
}

impl RegexCaptures {
    fn new(pattern: &str) -> Result<Self, Error> {
        Ok(Self {
            regex: regex::Regex::new(pattern)
                .map_err(|_| Error::Message(format!("invalid regular expression: {pattern}")))?,
        })
    }

    fn replace(&self, value: &str, replacement: &str) -> Option<String> {
        let captures = self.regex.captures(value)?;
        let mut result = String::new();
        captures.expand(replacement, &mut result);
        Some(result)
    }
}

#[allow(dead_code)]
fn _unused(_: Option<SeriesMetadata>) {}
