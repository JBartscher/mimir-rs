//! Strict YAML field validation for rule files, ported from yaml.v3 `KnownFields(true)`
//! used by github.com/grafana/mimir/pkg/mimirtool/rules/parser.go.

use serde::Deserialize;
use serde_yaml::{Mapping, Value};

const NS: &str = "rules.RuleNamespace";
const GROUP: &str = "rwrulefmt.RuleGroup";
const RULE: &str = "rulefmt.Rule";
const REMOTE_WRITE: &str = "rwrulefmt.RemoteWriteConfig";
const METADATA: &str = "metadata.Metadata";

const ROOT_FIELDS: &[&str] = &["namespace", "groups"];
const GROUP_FIELDS: &[&str] = &[
    "name",
    "interval",
    "evaluation_delay",
    "query_offset",
    "limit",
    "rules",
    "labels",
    "source_tenants",
    "align_evaluation_time_on_interval",
    "remote_write",
];
const RULE_FIELDS: &[&str] = &[
    "record",
    "alert",
    "expr",
    "for",
    "keep_firing_for",
    "labels",
    "annotations",
    "metadata",
];
const REMOTE_WRITE_FIELDS: &[&str] = &["url"];
const METADATA_FIELDS: &[&str] = &["type", "unit", "help"];

/// Rejects unknown rule-file keys with the same text and ordering as Go's
/// yaml.v3 decoder with KnownFields(true).
pub fn validate_known_fields(content: &[u8]) -> Result<(), String> {
    let text = String::from_utf8_lossy(content);
    let mut lines = key_lines(&text);
    let mut errors = Vec::new();
    for document in serde_yaml::Deserializer::from_slice(content) {
        let value = Value::deserialize(document).map_err(|err| err.to_string())?;
        if let Value::Mapping(mapping) = value {
            check_mapping(&mapping, NS, ROOT_FIELDS, &mut lines, &mut errors);
        }
    }
    if errors.is_empty() {
        return Ok(());
    }
    let mut out = String::from("yaml: unmarshal errors:");
    for (line, field, type_name) in errors {
        out.push_str(&format!(
            "\n  line {line}: field {field} not found in type {type_name}"
        ));
    }
    Err(out)
}

fn check_mapping(
    mapping: &Mapping,
    type_name: &'static str,
    allowed: &'static [&'static str],
    lines: &mut KeyLines,
    errors: &mut Vec<(usize, String, &'static str)>,
) {
    for (key, value) in mapping {
        let Some(key) = key.as_str() else {
            continue;
        };
        let line = lines.take(key);
        if key == "<<" {
            continue;
        }
        if !allowed.contains(&key) {
            errors.push((line, key.to_string(), type_name));
            continue;
        }
        match (type_name, key) {
            (NS, "groups") => check_sequence(value, GROUP, GROUP_FIELDS, lines, errors),
            (GROUP, "rules") => check_sequence(value, RULE, RULE_FIELDS, lines, errors),
            (GROUP, "remote_write") => {
                check_sequence(value, REMOTE_WRITE, REMOTE_WRITE_FIELDS, lines, errors)
            }
            (RULE, "metadata") => {
                if let Value::Mapping(metadata) = value {
                    check_mapping(metadata, METADATA, METADATA_FIELDS, lines, errors);
                }
            }
            _ => {}
        }
    }
}

fn check_sequence(
    value: &Value,
    type_name: &'static str,
    allowed: &'static [&'static str],
    lines: &mut KeyLines,
    errors: &mut Vec<(usize, String, &'static str)>,
) {
    if let Value::Sequence(items) = value {
        for item in items {
            if let Value::Mapping(mapping) = item {
                check_mapping(mapping, type_name, allowed, lines, errors);
            }
        }
    }
}

struct KeyLines {
    occurrences: std::collections::BTreeMap<String, Vec<usize>>,
    used: std::collections::BTreeMap<String, usize>,
}

impl KeyLines {
    fn take(&mut self, key: &str) -> usize {
        let used = self.used.entry(key.to_string()).or_default();
        let line = self
            .occurrences
            .get(key)
            .and_then(|lines| lines.get(*used).or_else(|| lines.last()))
            .copied()
            .unwrap_or(1);
        *used += 1;
        line
    }
}

fn key_lines(text: &str) -> KeyLines {
    let mut occurrences: std::collections::BTreeMap<String, Vec<usize>> =
        std::collections::BTreeMap::new();
    for (index, line) in text.lines().enumerate() {
        for key in mapping_keys(line) {
            occurrences.entry(key).or_default().push(index + 1);
        }
    }
    KeyLines {
        occurrences,
        used: std::collections::BTreeMap::new(),
    }
}

/// Extracts mapping keys at the start of a block entry, after a sequence dash,
/// or inside flow collections.
fn mapping_keys(line: &str) -> Vec<String> {
    let bytes = line.as_bytes();
    let mut keys = Vec::new();
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'#' => break,
            b'\'' | b'"' => {
                let quote = bytes[index];
                index += 1;
                while index < bytes.len() {
                    if bytes[index] == quote {
                        if quote == b'\'' && bytes.get(index + 1) == Some(&b'\'') {
                            index += 2;
                            continue;
                        }
                        break;
                    }
                    if quote == b'"' && bytes[index] == b'\\' {
                        index += 1;
                    }
                    index += 1;
                }
            }
            b'-' if index == 0 || bytes[..index].iter().all(|b| b.is_ascii_whitespace()) => {
                index += 1;
            }
            b':' => {
                let mut start = index;
                while start > 0 {
                    let previous = bytes[start - 1];
                    if previous.is_ascii_alphanumeric()
                        || matches!(previous, b'_' | b'-' | b'.' | b'/' | b'$')
                    {
                        start -= 1;
                    } else {
                        break;
                    }
                }
                if start < index {
                    let before = bytes[..start]
                        .iter()
                        .rev()
                        .find(|byte| !byte.is_ascii_whitespace());
                    let begins_key = start == 0
                        || bytes[..start].iter().all(|b| b.is_ascii_whitespace())
                        || matches!(before, Some(b'-' | b'{' | b',' | b'['))
                        || matches!(before, Some(b) if b.is_ascii_whitespace())
                            && bytes[..start]
                                .iter()
                                .rev()
                                .find(|b| !b.is_ascii_whitespace())
                                .is_some_and(|b| matches!(b, b'-' | b'{' | b',' | b'['));
                    if begins_key {
                        if let Ok(key) = std::str::from_utf8(&bytes[start..index]) {
                            if !key.is_empty() {
                                keys.push(key.to_string());
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        index += 1;
    }
    keys
}
