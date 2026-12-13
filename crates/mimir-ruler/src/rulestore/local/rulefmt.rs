//! Prometheus rulefmt YAML parsing used by the local rule store.
//!
//! Ported from github.com/prometheus/prometheus/model/rulefmt/rulefmt.go
//! (Parse, ParseFile and validation), with Mimir's parser and UTF-8 name
//! validation hardcoded exactly like local.go does.

use std::collections::BTreeMap;

use mimir_config::{parse_model_duration, ModelDuration};
use mimir_promql::promqlext;
use mimir_promql::Parser;
use mimir_proto::compat::PromLabel;
use mimir_proto::rulespb::{FormattedRule, FormattedRuleGroup};
use serde_yaml::{Mapping, Value};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleGroups {
    pub groups: Vec<FormattedRuleGroup>,
}

fn key(name: &str) -> Value {
    Value::String(name.to_string())
}

fn get<'a>(map: &'a Mapping, name: &str) -> Option<&'a Value> {
    map.get(key(name))
}

fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Sequence(_) => "sequence",
        Value::Mapping(_) => "map",
        Value::Tagged(_) => "tagged",
    }
}

fn parse_duration(value: &Value, field: &str) -> Result<i64, String> {
    match value {
        Value::Null => Ok(0),
        Value::Number(n) => {
            let Some(v) = n.as_i64() else {
                return Err(format!("invalid {field}: {}", type_name(value)));
            };
            if v == 0 {
                Ok(0)
            } else {
                Err(format!(
                    "cannot unmarshal non-zero integer {v} into time.Duration"
                ))
            }
        }
        Value::String(s) => parse_model_duration(s).map_err(|e| format!("invalid {field}: {e}")),
        _ => Err(format!("invalid {field}: {}", type_name(value))),
    }
}

fn parse_labels(map: &Mapping, field: &str) -> Result<Vec<PromLabel>, String> {
    let mut out = Vec::new();
    let Some(value) = get(map, field) else {
        return Ok(out);
    };
    let Value::Mapping(values) = value else {
        return Err(format!("{field} must be a map"));
    };
    for (k, v) in values {
        let (Some(k), Some(v)) = (k.as_str(), v.as_str()) else {
            return Err(format!("{field} must contain string values"));
        };
        out.push(PromLabel {
            name: k.to_string(),
            value: v.to_string(),
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

fn parse_string_field(map: &Mapping, field: &str) -> String {
    get(map, field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn parse_rule(value: &Value) -> Result<FormattedRule, String> {
    let Value::Mapping(map) = value else {
        return Err("rule must be a map".to_string());
    };
    for field in map.keys() {
        let Some(name) = field.as_str() else {
            continue;
        };
        if !matches!(
            name,
            "record"
                | "alert"
                | "expr"
                | "for"
                | "keep_firing_for"
                | "labels"
                | "annotations"
                | "metadata"
        ) {
            return Err(format!("field {name} not found in type rulefmt.Rule"));
        }
    }
    let for_nanos = match get(map, "for") {
        Some(v) => parse_duration(v, "for")?,
        None => 0,
    };
    let keep_firing_for_nanos = match get(map, "keep_firing_for") {
        Some(v) => parse_duration(v, "keep_firing_for")?,
        None => 0,
    };
    Ok(FormattedRule {
        record: parse_string_field(map, "record"),
        alert: parse_string_field(map, "alert"),
        expr: parse_string_field(map, "expr"),
        for_nanos,
        keep_firing_for_nanos,
        labels: parse_labels(map, "labels")?,
        annotations: parse_labels(map, "annotations")?,
    })
}

fn parse_rule_group(value: &Value) -> Result<FormattedRuleGroup, String> {
    let Value::Mapping(map) = value else {
        return Err("rule group must be a map".to_string());
    };
    for field in map.keys() {
        let Some(name) = field.as_str() else {
            continue;
        };
        if !matches!(
            name,
            "name"
                | "interval"
                | "evaluation_delay"
                | "query_offset"
                | "limit"
                | "rules"
                | "labels"
                | "source_tenants"
                | "align_evaluation_time_on_interval"
        ) {
            return Err(format!("field {name} not found in type rulefmt.RuleGroup"));
        }
    }

    let mut group = FormattedRuleGroup {
        name: parse_string_field(map, "name"),
        labels: parse_labels(map, "labels")?,
        ..Default::default()
    };
    if let Some(value) = get(map, "interval") {
        group.interval_nanos = parse_duration(value, "interval")?;
    }
    if let Some(value) = get(map, "evaluation_delay") {
        group.evaluation_delay_nanos = parse_duration(value, "evaluation_delay")?;
    }
    if let Some(value) = get(map, "query_offset") {
        group.query_offset_nanos = parse_duration(value, "query_offset")?;
    }
    if let Some(value) = get(map, "limit") {
        if let Some(limit) = value.as_i64() {
            group.limit = limit as i32;
        } else {
            return Err("limit must be an integer".to_string());
        }
    }
    if let Some(Value::Sequence(values)) = get(map, "source_tenants") {
        group.source_tenants = values
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| "source_tenants must contain strings".to_string())
            })
            .collect::<Result<_, _>>()?;
    }
    if let Some(value) = get(map, "align_evaluation_time_on_interval") {
        group.align_evaluation_time_on_interval = value.as_bool().unwrap_or(false);
    }
    if let Some(Value::Sequence(rules)) = get(map, "rules") {
        group.rules = rules
            .iter()
            .map(parse_rule)
            .collect::<Result<Vec<_>, _>>()?;
    }
    Ok(group)
}

fn validate_rule(rule: &FormattedRule, group_name: &str, rule_index: usize) -> Vec<String> {
    let mut errors = Vec::new();
    let rule_name = if !rule.alert.is_empty() {
        rule.alert.as_str()
    } else {
        rule.record.as_str()
    };
    let wrap = |message: String| {
        format!(
            "group {:?}, rule {}, {:?}: {}",
            group_name,
            rule_index + 1,
            rule_name,
            message
        )
    };
    if !rule.record.is_empty() && !rule.alert.is_empty() {
        errors.push(wrap(
            "only one of 'record' and 'alert' must be set".to_string(),
        ));
    }
    if rule.record.is_empty() && rule.alert.is_empty() {
        errors.push(wrap("one of 'record' or 'alert' must be set".to_string()));
    }
    if rule.expr.is_empty() {
        errors.push(wrap("field 'expr' must be set in rule".to_string()));
    } else {
        let parser = promqlext::new_promql_parser();
        if let (_, Err(e)) = parser.parse_expr(&rule.expr) {
            errors.push(wrap(format!("could not parse expression: {e}")));
        }
    }
    if !rule.record.is_empty() {
        if !rule.annotations.is_empty() {
            errors.push(wrap(
                "invalid field 'annotations' in recording rule".to_string(),
            ));
        }
        if rule.for_nanos != 0 {
            errors.push(wrap("invalid field 'for' in recording rule".to_string()));
        }
        if rule.keep_firing_for_nanos != 0 {
            errors.push(wrap(
                "invalid field 'keep_firing_for' in recording rule".to_string(),
            ));
        }
        // UTF-8 validation scheme accepts any non-empty name.
        if rule.record.is_empty() {
            errors.push(wrap(format!(
                "invalid recording rule name: {}",
                rule.record
            )));
        }
        if rule.record.contains('{') || rule.record.contains('}') {
            errors.push(wrap(format!(
                "braces present in the recording rule name; should it be in expr?: {}",
                rule.record
            )));
        }
    }
    for label in &rule.labels {
        if label.name == "__name__" {
            errors.push(wrap(format!("invalid label name: {}", label.name)));
        }
        if !is_valid_utf8_label_value(&label.value) {
            errors.push(wrap(format!("invalid label value: {}", label.value)));
        }
    }
    for label in &rule.annotations {
        if label.name == "__name__" {
            errors.push(wrap(format!("invalid annotation name: {}", label.name)));
        }
    }
    errors
}

fn is_valid_utf8_label_value(_value: &str) -> bool {
    // The UTF-8 validation scheme accepts any label value.
    true
}

fn validate(groups: &RuleGroups) -> Vec<String> {
    let mut errors = Vec::new();
    let mut names = BTreeMap::<&str, usize>::new();
    for (group_index, group) in groups.groups.iter().enumerate() {
        if group.name.is_empty() {
            errors.push(format!(
                "{}:{} Groupname must not be empty",
                group_index + 1,
                1
            ));
        }
        if names.insert(group.name.as_str(), group_index).is_some() {
            errors.push(format!(
                "{}:{} groupname: {:?} is repeated in the same file",
                group_index + 1,
                1,
                group.name
            ));
        }
        for label in &group.labels {
            if label.name == "__name__" {
                errors.push(format!("invalid label name: {}", label.name));
            }
            if !is_valid_utf8_label_value(&label.value) {
                errors.push(format!("invalid label value: {}", label.value));
            }
        }
        for (rule_index, rule) in group.rules.iter().enumerate() {
            errors.extend(validate_rule(rule, &group.name, rule_index));
        }
    }
    errors
}

/// Ported from rulefmt.Parse: parses and validates the first YAML document.
pub fn parse(content: &[u8], ignore_unknown_fields: bool) -> (Option<RuleGroups>, Vec<String>) {
    let text = String::from_utf8_lossy(content);
    let mut errors = Vec::new();
    let value: Value = match serde_yaml::from_str(&text) {
        Ok(value) => value,
        Err(e) => {
            errors.push(e.to_string());
            return (None, errors);
        }
    };

    if !ignore_unknown_fields {
        if let Value::Mapping(map) = &value {
            for field in map.keys() {
                let Some(name) = field.as_str() else {
                    continue;
                };
                if name != "groups" {
                    errors.push(format!("field {name} not found in type rulefmt.RuleGroups"));
                }
            }
        }
        if !errors.is_empty() {
            return (None, errors);
        }
    }

    let groups = match value {
        Value::Mapping(map) => match map.get(key("groups")) {
            Some(Value::Sequence(groups)) => groups
                .iter()
                .map(parse_rule_group)
                .collect::<Result<Vec<_>, _>>()
                .map(|groups| RuleGroups { groups }),
            Some(_) => Err("groups must be a sequence".to_string()),
            None => Ok(RuleGroups::default()),
        },
        Value::Null => Ok(RuleGroups::default()),
        _ => Err("rule groups must be a map".to_string()),
    };

    let groups = match groups {
        Ok(groups) => groups,
        Err(e) => {
            errors.push(e);
            return (None, errors);
        }
    };

    errors.extend(validate(&groups));
    if errors.is_empty() {
        (Some(groups), errors)
    } else {
        (None, errors)
    }
}

/// Ported from rulefmt.ParseFile.
pub fn parse_file(
    path: &std::path::Path,
    ignore_unknown_fields: bool,
) -> (Option<RuleGroups>, Vec<String>) {
    let content = match std::fs::read(path) {
        Ok(content) => content,
        Err(e) => return (None, vec![format!("{}: {}", path.display(), e)]),
    };
    let (groups, errors) = parse(&content, ignore_unknown_fields);
    let errors = errors
        .into_iter()
        .map(|e| format!("{}: {}", path.display(), e))
        .collect();
    (groups, errors)
}

/// Unused in local storage but kept to match the duration type semantics.
pub fn duration_from_model(duration: ModelDuration) -> i64 {
    duration.0
}
