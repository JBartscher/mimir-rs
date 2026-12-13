//! Ported from github.com/grafana/mimir/pkg/mimirtool/config/value.go.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::inspect::InspectedEntry;

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Value {
    #[default]
    Unset,
    String(String),
    Bool(bool),
    Int(i64),
    Float(f64),
    Duration(i64),
    StringList(Vec<String>),
    DurationList(Vec<i64>),
    Url(String),
    Time(String),
    StringMap(Vec<(String, String)>),
    FloatMap(Vec<(String, f64)>),
    /// Free-form values (e.g. relabel configs) kept as YAML.
    Yaml(serde_yaml::Value),
    Slice(Vec<InspectedEntry>),
}

impl Value {
    pub fn is_unset(&self) -> bool {
        matches!(self, Value::Unset)
    }

    pub fn is_slice(&self) -> bool {
        matches!(self, Value::Slice(_))
    }

    pub fn as_string(&self) -> String {
        match self {
            Value::String(value) => value.clone(),
            Value::Url(value) => value.clone(),
            Value::Time(value) => value.clone(),
            _ => String::new(),
        }
    }

    pub fn as_bool(&self) -> bool {
        match self {
            Value::Bool(value) => *value,
            _ => false,
        }
    }

    pub fn as_int(&self) -> i64 {
        match self {
            Value::Int(value) => *value,
            _ => 0,
        }
    }

    pub fn as_float(&self) -> f64 {
        match self {
            Value::Float(value) => *value,
            _ => 0.0,
        }
    }

    pub fn as_string_list(&self) -> Vec<String> {
        match self {
            Value::StringList(values) => values.clone(),
            _ => Vec::new(),
        }
    }

    pub fn as_duration(&self) -> i64 {
        match self {
            Value::Duration(value) => *value,
            _ => 0,
        }
    }

    pub fn as_duration_list(&self) -> Vec<i64> {
        match self {
            Value::DurationList(values) => values.clone(),
            _ => Vec::new(),
        }
    }

    pub fn as_url(&self) -> String {
        match self {
            Value::Url(value) => value.clone(),
            _ => String::new(),
        }
    }

    pub fn as_time(&self) -> String {
        match self {
            Value::Time(value) => value.clone(),
            _ => String::new(),
        }
    }

    pub fn as_slice(&self) -> &[InspectedEntry] {
        match self {
            Value::Slice(entries) => entries,
            _ => &[],
        }
    }

    pub fn as_interface_yaml(&self) -> serde_yaml::Value {
        match self {
            Value::Unset => serde_yaml::Value::Null,
            Value::String(value) => serde_yaml::Value::String(value.clone()),
            Value::Bool(value) => serde_yaml::Value::Bool(*value),
            Value::Int(value) => serde_yaml::Value::Number((*value).into()),
            Value::Float(value) => serde_yaml::Value::Number(serde_yaml::Number::from(*value)),
            Value::Duration(value) => {
                serde_yaml::Value::String(mimir_config::format_go_duration(*value))
            }
            Value::StringList(values) => serde_yaml::Value::Sequence(
                values
                    .iter()
                    .map(|value| serde_yaml::Value::String(value.clone()))
                    .collect(),
            ),
            Value::DurationList(values) => serde_yaml::Value::Sequence(
                values
                    .iter()
                    .map(|value| {
                        serde_yaml::Value::String(mimir_config::format_go_duration(*value))
                    })
                    .collect(),
            ),
            Value::Url(value) => serde_yaml::Value::String(redact_url(value)),
            Value::Time(value) => serde_yaml::Value::String(value.clone()),
            Value::StringMap(entries) => {
                let mut mapping = serde_yaml::Mapping::new();
                for (key, value) in entries {
                    mapping.insert(
                        serde_yaml::Value::String(key.clone()),
                        serde_yaml::Value::String(value.clone()),
                    );
                }
                serde_yaml::Value::Mapping(mapping)
            }
            Value::FloatMap(entries) => {
                let mut mapping = serde_yaml::Mapping::new();
                for (key, value) in entries {
                    mapping.insert(
                        serde_yaml::Value::String(key.clone()),
                        serde_yaml::Value::Number(serde_yaml::Number::from(*value)),
                    );
                }
                serde_yaml::Value::Mapping(mapping)
            }
            Value::Yaml(value) => value.clone(),
            Value::Slice(entries) => serde_yaml::Value::Sequence(
                entries.iter().map(InspectedEntry::to_yaml_value).collect(),
            ),
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Unset => write!(formatter, "<nil>"),
            Value::String(value) => write!(formatter, "{value}"),
            Value::Bool(value) => write!(formatter, "{value}"),
            Value::Int(value) => write!(formatter, "{value}"),
            Value::Float(value) => write!(formatter, "{value}"),
            Value::Duration(value) => {
                write!(formatter, "{}", mimir_config::format_go_duration(*value))
            }
            Value::StringList(values) => write!(formatter, "{}", values.join(",")),
            Value::DurationList(values) => write!(
                formatter,
                "{}",
                values
                    .iter()
                    .map(|value| mimir_config::format_go_duration(*value))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Value::Url(value) => write!(formatter, "{value}"),
            Value::Time(value) => write!(formatter, "{value}"),
            Value::StringMap(entries) => write!(
                formatter,
                "{}",
                entries
                    .iter()
                    .map(|(key, value)| format!("{key}={value}"))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Value::FloatMap(entries) => write!(
                formatter,
                "{}",
                entries
                    .iter()
                    .map(|(key, value)| format!("{key}={value}"))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Value::Yaml(value) => write!(formatter, "{value:?}"),
            Value::Slice(entries) => write!(
                formatter,
                "{:?}",
                entries
                    .iter()
                    .map(InspectedEntry::to_yaml_value)
                    .collect::<Vec<_>>()
            ),
        }
    }
}

impl Serialize for Value {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.as_interface_yaml().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_yaml::Value::deserialize(deserializer)?;
        Ok(Value::Yaml(value))
    }
}

pub fn nil() -> Value {
    Value::Unset
}

pub fn string_value(value: impl Into<String>) -> Value {
    Value::String(value.into())
}

pub fn int_value(value: i64) -> Value {
    Value::Int(value)
}

pub fn bool_value(value: bool) -> Value {
    Value::Bool(value)
}

fn redact_url(raw: &str) -> String {
    let Some(scheme_end) = raw.find("://") else {
        return raw.to_string();
    };
    let after_scheme = scheme_end + 3;
    let authority_end = raw[after_scheme..]
        .find(['/', '?', '#'])
        .map_or(raw.len(), |index| after_scheme + index);
    let authority = &raw[after_scheme..authority_end];
    let Some(at_pos) = authority.rfind('@') else {
        return raw.to_string();
    };
    let userinfo = &authority[..at_pos];
    let Some(colon_pos) = userinfo.find(':') else {
        return raw.to_string();
    };
    format!(
        "{}xxxxx{}",
        &raw[..after_scheme + colon_pos + 1],
        &raw[after_scheme + at_pos..]
    )
}
