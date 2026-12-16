//! Ported from github.com/grafana/mimir/pkg/mimirtool/rules/rwrulefmt/rulefmt.go.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_yaml::Value;

pub const MIMIR_BACKEND: &str = "mimir";

pub fn marshal_namespace_yaml(
    namespace: &crate::rules::parser::RuleNamespace,
) -> Result<String, String> {
    let mut root = serde_yaml::Mapping::new();
    if !namespace.namespace.is_empty() {
        root.insert(key("namespace"), Value::String(namespace.namespace.clone()));
    }
    let groups = namespace
        .groups
        .iter()
        .map(rule_group_value)
        .collect::<Result<Vec<_>, _>>()?;
    root.insert(key("groups"), Value::Sequence(groups));
    mimir_config::yaml_v3_emit::marshal_struct(&Value::Mapping(root))
}

pub fn marshal_rule_groups_map(
    groups: &BTreeMap<String, Vec<RuleGroup>>,
) -> Result<String, String> {
    let mut root = serde_yaml::Mapping::new();
    for (namespace, groups) in groups {
        root.insert(
            Value::String(namespace.clone()),
            Value::Sequence(
                groups
                    .iter()
                    .map(rule_group_value)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
        );
    }
    mimir_config::yaml_v3_emit::sort_mapping_like_go(&mut root)?;
    mimir_config::yaml_v3_emit::marshal_struct(&Value::Mapping(root))
}

pub fn marshal_rule_group(group: &RuleGroup) -> Result<String, String> {
    mimir_config::yaml_v3_emit::marshal_struct(&rule_group_value(group)?)
}

fn key(value: &str) -> Value {
    Value::String(value.to_string())
}

/// yaml.v3 Marshal of rwrulefmt.RuleGroup: rulefmt.RuleGroup fields (inline) in struct order,
/// then RWConfigs.
fn rule_group_value(group: &RuleGroup) -> Result<Value, String> {
    let mut out = serde_yaml::Mapping::new();
    out.insert(key("name"), key(&group.name));
    if group.interval != 0 {
        out.insert(key("interval"), key(&format_duration(group.interval)));
    }
    if let Some(value) = group.evaluation_delay {
        out.insert(key("evaluation_delay"), key(&format_duration(value)));
    }
    if let Some(value) = group.query_offset {
        out.insert(key("query_offset"), key(&format_duration(value)));
    }
    if group.limit != 0 {
        out.insert(key("limit"), Value::Number(group.limit.into()));
    }
    out.insert(
        key("rules"),
        Value::Sequence(
            group
                .rules
                .iter()
                .map(rule_value)
                .collect::<Result<Vec<_>, _>>()?,
        ),
    );
    if let Some(labels) = group.labels.as_ref().filter(|labels| !labels.is_empty()) {
        out.insert(key("labels"), string_map_value(labels)?);
    }
    if !group.source_tenants.is_empty() {
        out.insert(
            key("source_tenants"),
            Value::Sequence(
                group
                    .source_tenants
                    .iter()
                    .map(|tenant| key(tenant))
                    .collect(),
            ),
        );
    }
    if group.align_evaluation_time_on_interval {
        out.insert(key("align_evaluation_time_on_interval"), Value::Bool(true));
    }
    if !group.remote_write.is_empty() {
        out.insert(
            key("remote_write"),
            Value::Sequence(
                group
                    .remote_write
                    .iter()
                    .map(|rw| {
                        let mut value = serde_yaml::Mapping::new();
                        value.insert(key("url"), key(&rw.url));
                        Value::Mapping(value)
                    })
                    .collect(),
            ),
        );
    }
    Ok(Value::Mapping(out))
}

fn rule_value(rule: &Rule) -> Result<Value, String> {
    let mut out = serde_yaml::Mapping::new();
    if !rule.record.is_empty() {
        out.insert(key("record"), key(&rule.record));
    }
    if !rule.alert.is_empty() {
        out.insert(key("alert"), key(&rule.alert));
    }
    out.insert(key("expr"), key(&rule.expr));
    if rule.r#for != 0 {
        out.insert(key("for"), key(&format_duration(rule.r#for)));
    }
    if rule.keep_firing_for != 0 {
        out.insert(
            key("keep_firing_for"),
            key(&format_duration(rule.keep_firing_for)),
        );
    }
    if let Some(labels) = rule.labels.as_ref().filter(|labels| !labels.is_empty()) {
        out.insert(key("labels"), string_map_value(labels)?);
    }
    if let Some(annotations) = rule.annotations.as_ref().filter(|map| !map.is_empty()) {
        out.insert(key("annotations"), string_map_value(annotations)?);
    }
    if let Some(metadata) = &rule.metadata {
        let mut value = serde_yaml::Mapping::new();
        if !metadata.metric_type.is_empty() {
            value.insert(key("type"), key(&metadata.metric_type));
        }
        if !metadata.unit.is_empty() {
            value.insert(key("unit"), key(&metadata.unit));
        }
        if !metadata.help.is_empty() {
            value.insert(key("help"), key(&metadata.help));
        }
        out.insert(key("metadata"), Value::Mapping(value));
    }
    Ok(Value::Mapping(out))
}

fn string_map_value(map: &indexmap::IndexMap<String, String>) -> Result<Value, String> {
    let mut out = serde_yaml::Mapping::new();
    for (key, value) in map {
        out.insert(Value::String(key.clone()), Value::String(value.clone()));
    }
    mimir_config::yaml_v3_emit::sort_mapping_like_go(&mut out)?;
    Ok(Value::Mapping(out))
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleGroup {
    pub name: String,
    #[serde(default, skip_serializing_if = "is_zero_i64", with = "duration_value")]
    pub interval: i64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "opt_duration_value"
    )]
    pub query_offset: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "opt_duration_value"
    )]
    pub evaluation_delay: Option<i64>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub limit: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<indexmap::IndexMap<String, String>>,
    #[serde(default)]
    pub rules: Vec<Rule>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_tenants: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub align_evaluation_time_on_interval: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub remote_write: Vec<RemoteWriteConfig>,
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

pub mod duration_value {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &i64, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&crate::rules::rwrulefmt::format_duration(*value))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<i64, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = serde_yaml::Value::deserialize(deserializer)?;
        crate::rules::rwrulefmt::parse_duration_value(&raw).map_err(serde::de::Error::custom)
    }
}

pub mod opt_duration_value {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &Option<i64>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(value) => {
                serializer.serialize_str(&crate::rules::rwrulefmt::format_duration(*value))
            }
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = serde_yaml::Value::deserialize(deserializer)?;
        if raw.is_null() {
            return Ok(None);
        }
        crate::rules::rwrulefmt::parse_duration_value(&raw)
            .map(Some)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub record: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub alert: String,
    #[serde(default)]
    pub expr: String,
    #[serde(default, skip_serializing_if = "is_zero_i64", with = "duration_value")]
    pub r#for: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64", with = "duration_value")]
    pub keep_firing_for: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<indexmap::IndexMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<indexmap::IndexMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<RuleMetadata>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleMetadata {
    #[serde(default, rename = "type", skip_serializing_if = "String::is_empty")]
    pub metric_type: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub unit: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub help: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteWriteConfig {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub url: String,
}

pub fn format_duration(ms: i64) -> String {
    crate::rules::rulefmt::format_duration(ms)
}

/// model.Duration.UnmarshalYAML: the scalar is decoded into a string first; null keeps zero.
pub fn parse_duration_value(value: &Value) -> Result<i64, String> {
    match value {
        Value::Null => Ok(0),
        Value::Number(n) => parse_prometheus_duration(&n.to_string()),
        Value::Bool(b) => parse_prometheus_duration(&b.to_string()),
        Value::String(s) => parse_prometheus_duration(s),
        _ => Err("cannot unmarshal into string".to_string()),
    }
}

pub fn parse_prometheus_duration(input: &str) -> Result<i64, String> {
    crate::rules::rulefmt::parse_duration(input)
}
