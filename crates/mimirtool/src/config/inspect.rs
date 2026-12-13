//! Ported from github.com/grafana/mimir/pkg/mimirtool/config/inspect.go.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::value::Value;

pub const NOT_IN_YAML: &str = "not-in-yaml";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EntryKind {
    Block,
    Field,
    Map,
    #[default]
    Unknown,
}

impl EntryKind {
    fn parse(value: &str) -> Self {
        match value {
            "block" => EntryKind::Block,
            "field" => EntryKind::Field,
            "map" => EntryKind::Map,
            _ => EntryKind::Unknown,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InspectedEntry {
    #[serde(default)]
    pub kind: EntryKind,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub desc: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub block_entries: Vec<InspectedEntry>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub block_flags_prefix: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub block_flags_prefixes: Vec<String>,
    #[serde(default)]
    pub field_value: Value,
    #[serde(default)]
    pub field_default_value: Value,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub field_flag: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub field_type: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub field_category: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_element: Option<Box<InspectedEntry>>,
}

impl InspectedEntry {
    pub fn new_block(name: impl Into<String>) -> Self {
        Self {
            kind: EntryKind::Block,
            name: name.into(),
            ..Self::default()
        }
    }

    pub fn find(&self, path: &str) -> Option<&InspectedEntry> {
        if path.is_empty() {
            return Some(self);
        }
        let (next, rest) = split_path(path);
        if self.kind != EntryKind::Block {
            return None;
        }
        self.block_entries
            .iter()
            .find(|entry| entry.name == next)
            .and_then(|entry| entry.find(rest))
    }

    pub fn find_mut(&mut self, path: &str) -> Option<&mut InspectedEntry> {
        if path.is_empty() {
            return Some(self);
        }
        let (next, rest) = split_path(path);
        if self.kind != EntryKind::Block {
            return None;
        }
        self.block_entries
            .iter_mut()
            .find(|entry| entry.name == next)
            .and_then(|entry| entry.find_mut(rest))
    }

    pub fn get_value(&self, path: &str) -> Result<&Value, String> {
        self.find(path)
            .map(|entry| &entry.field_value)
            .ok_or_else(|| parameter_not_found(path))
    }

    pub fn must_get_value(&self, path: &str) -> &Value {
        match self.get_value(path) {
            Ok(value) => value,
            Err(err) => panic!("{err}"),
        }
    }

    pub fn get_default_value(&self, path: &str) -> Result<&Value, String> {
        self.find(path)
            .map(|entry| &entry.field_default_value)
            .ok_or_else(|| parameter_not_found(path))
    }

    pub fn must_get_default_value(&self, path: &str) -> &Value {
        match self.get_default_value(path) {
            Ok(value) => value,
            Err(err) => panic!("{err}"),
        }
    }

    pub fn get_flag(&self, path: &str) -> Result<String, String> {
        self.find(path)
            .map(|entry| entry.field_flag.clone())
            .ok_or_else(|| parameter_not_found(path))
    }

    pub fn set_value(&mut self, path: &str, value: Value) -> Result<(), String> {
        let entry = self
            .find_mut(path)
            .ok_or_else(|| parameter_not_found(path))?;
        entry.field_value = value;
        Ok(())
    }

    pub fn set_default_value(&mut self, path: &str, value: Value) -> Result<(), String> {
        let entry = self
            .find_mut(path)
            .ok_or_else(|| parameter_not_found(path))?;
        entry.field_default_value = value;
        Ok(())
    }

    pub fn delete(&mut self, path: &str) -> Result<(), String> {
        self.delete_inner(path)
            .map_err(|_| parameter_not_found(path))
    }

    fn delete_inner(&mut self, path: &str) -> Result<(), ()> {
        let (next, rest) = split_path(path);
        let index = self
            .block_entries
            .iter()
            .position(|entry| entry.name == next)
            .ok_or(())?;
        if rest.is_empty() {
            self.block_entries.remove(index);
            return Ok(());
        }
        self.block_entries[index].delete_inner(rest)?;
        if self.block_entries[index].block_entries.is_empty() {
            self.block_entries.remove(index);
        }
        Ok(())
    }

    pub fn walk(&self) -> Vec<(String, Value)> {
        let mut out = Vec::new();
        self.walk_inner("", &mut out);
        out
    }

    fn walk_inner(&self, prefix: &str, out: &mut Vec<(String, Value)>) {
        for entry in &self.block_entries {
            let path = if prefix.is_empty() {
                entry.name.clone()
            } else {
                format!("{prefix}.{}", entry.name)
            };
            if entry.kind == EntryKind::Field {
                out.push((path, entry.field_value.clone()));
            } else {
                entry.walk_inner(&path, out);
            }
        }
    }

    pub fn to_yaml_value(&self) -> serde_yaml::Value {
        let mut combined = serde_yaml::Mapping::new();
        for entry in &self.block_entries {
            if entry.kind == EntryKind::Field {
                if !entry.field_value.is_unset() {
                    combined.insert(
                        serde_yaml::Value::String(entry.name.clone()),
                        entry.field_value.as_interface_yaml(),
                    );
                }
            } else if entry.name != NOT_IN_YAML {
                let sub = entry.to_yaml_value();
                if !sub.as_mapping().is_none_or(|mapping| mapping.is_empty()) {
                    combined.insert(serde_yaml::Value::String(entry.name.clone()), sub);
                }
            }
        }
        serde_yaml::Value::Mapping(combined)
    }

    pub fn marshal_yaml_string(&self) -> Result<String, String> {
        mimir_config::yaml_v3_emit::marshal_generic(&self.to_yaml_value())
    }

    pub fn unmarshal_json_value(&mut self, value: &serde_json::Value) -> Result<(), String> {
        self.unmarshal_yaml_value(&json_to_yaml(value))
    }

    pub fn unmarshal_yaml_value(&mut self, value: &serde_yaml::Value) -> Result<(), String> {
        if self.field_type == "slice" {
            let sequence = value
                .as_sequence()
                .ok_or_else(|| format!("could not unmarshal {}: not a sequence", self.name))?;
            let element = self
                .field_element
                .as_ref()
                .ok_or_else(|| format!("could not unmarshal {}: missing element", self.name))?;
            let mut decoded = Vec::with_capacity(sequence.len());
            for item in sequence {
                let mut entry = (**element).clone();
                entry.field_value = Value::Unset;
                entry.field_default_value = Value::Unset;
                entry.unmarshal_yaml_value(item)?;
                decoded.push(entry);
            }
            self.field_value = Value::Slice(decoded);
            return Ok(());
        }

        if self.kind == EntryKind::Field {
            self.field_value = self.decode_value(value)?;
            return Ok(());
        }

        let mapping = value
            .as_mapping()
            .ok_or_else(|| format!("cannot unmarshal {} into block", self.name))?;
        for (key, sub_value) in mapping {
            let Some(key) = key.as_str() else {
                continue;
            };
            for entry in &mut self.block_entries {
                if entry.name == key {
                    entry.unmarshal_yaml_value(sub_value)?;
                }
            }
        }
        Ok(())
    }

    pub fn decode_value(&self, value: &serde_yaml::Value) -> Result<Value, String> {
        if value.is_null() {
            return Ok(Value::Unset);
        }
        match self.field_type.as_str() {
            "string" => Ok(Value::String(yaml_to_go_string(value))),
            "boolean" => value
                .as_bool()
                .map(Value::Bool)
                .ok_or_else(|| format!("cannot unmarshal {:?} into boolean", value)),
            "int" => value
                .as_i64()
                .or_else(|| value.as_u64().map(|value| value as i64))
                .or_else(|| value.as_f64().map(|value| value as i64))
                .map(Value::Int)
                .ok_or_else(|| format!("cannot unmarshal {:?} into int", value)),
            "float" => value
                .as_f64()
                .map(Value::Float)
                .ok_or_else(|| format!("cannot unmarshal {:?} into float", value)),
            "duration" => decode_duration_value(value),
            "time" => Ok(Value::Time(decode_go_time(value))),
            "url" => Ok(Value::Url(match value {
                serde_yaml::Value::Mapping(mapping) => yaml_url_to_string(mapping),
                _ => yaml_to_go_string(value),
            })),
            "list of strings" => decode_string_list(value),
            "list of durations" => decode_duration_list(value),
            "map of string to string" | "map of tracker name (string) to matcher (string)" => {
                let mut entries = Vec::new();
                if let Some(mapping) = value.as_mapping() {
                    for (key, value) in mapping {
                        entries.push((yaml_to_go_string(key), yaml_to_go_string(value)));
                    }
                }
                Ok(Value::StringMap(entries))
            }
            "map of string to float64" => {
                let mut entries = Vec::new();
                if let Some(mapping) = value.as_mapping() {
                    for (key, value) in mapping {
                        entries.push((yaml_to_go_string(key), value.as_f64().unwrap_or(0.0)));
                    }
                }
                Ok(Value::FloatMap(entries))
            }
            other => {
                if other.starts_with("map") {
                    let mut entries = Vec::new();
                    if let Some(mapping) = value.as_mapping() {
                        for (key, value) in mapping {
                            entries.push((yaml_to_go_string(key), yaml_to_go_string(value)));
                        }
                    }
                    Ok(Value::StringMap(entries))
                } else {
                    Ok(Value::Yaml(value.clone()))
                }
            }
        }
    }

    pub fn walk_defaults(&self) -> Vec<(String, Value)> {
        let mut out = Vec::new();
        self.walk_defaults_inner("", &mut out);
        out
    }

    fn walk_defaults_inner(&self, prefix: &str, out: &mut Vec<(String, Value)>) {
        for entry in &self.block_entries {
            let path = if prefix.is_empty() {
                entry.name.clone()
            } else {
                format!("{prefix}.{}", entry.name)
            };
            if entry.kind == EntryKind::Field {
                out.push((path, entry.field_default_value.clone()));
            } else {
                entry.walk_defaults_inner(&path, out);
            }
        }
    }

    pub fn clone_entry(&self) -> Self {
        self.clone()
    }
}

fn parameter_not_found(path: &str) -> String {
    format!("could not find parameter with this path: {path}")
}

fn split_path(path: &str) -> (&str, &str) {
    match path.split_once('.') {
        Some((first, rest)) => (first, rest),
        None => (path, ""),
    }
}

pub fn yaml_to_go_string(value: &serde_yaml::Value) -> String {
    match value {
        serde_yaml::Value::String(value) => value.clone(),
        serde_yaml::Value::Bool(value) => value.to_string(),
        serde_yaml::Value::Number(value) => value.to_string(),
        serde_yaml::Value::Null => String::new(),
        other => serde_yaml::to_string(other)
            .unwrap_or_default()
            .trim_end()
            .to_string(),
    }
}

fn decode_duration_value(value: &serde_yaml::Value) -> Result<Value, String> {
    match value {
        serde_yaml::Value::Number(number) => number
            .as_i64()
            .map(Value::Duration)
            .ok_or_else(|| format!("failed to decode duration: {value:?}")),
        serde_yaml::Value::String(raw) => decode_duration_in_various_formats_str(raw),
        _ => Err(format!("failed to decode duration: {value:?}")),
    }
}

pub fn decode_duration_in_various_formats_str(raw: &str) -> Result<Value, String> {
    if let Ok(nanos) = mimir_config::parse_go_duration(raw) {
        return Ok(Value::Duration(nanos));
    }
    if let Ok(nanos) = mimir_config::parse_model_duration(raw) {
        return Ok(Value::Duration(nanos));
    }
    Err(format!("failed to decode duration: {raw:?}"))
}

pub fn decode_duration_in_various_formats(value: &serde_yaml::Value) -> Result<i64, String> {
    match decode_duration_value(value)? {
        Value::Duration(nanos) => Ok(nanos),
        _ => Err("failed to decode duration".to_string()),
    }
}

fn yaml_url_to_string(mapping: &serde_yaml::Mapping) -> String {
    let get = |key: &str| {
        mapping
            .get(serde_yaml::Value::String(key.to_string()))
            .and_then(|value| value.as_str())
            .unwrap_or("")
    };
    let scheme = get("Scheme");
    let host = get("Host");
    let path = get("Path");
    let opaque = get("Opaque");
    if scheme.is_empty() && host.is_empty() && path.is_empty() && opaque.is_empty() {
        return String::new();
    }
    let mut out = if !opaque.is_empty() {
        format!("{scheme}:{opaque}")
    } else {
        let mut out = format!("{scheme}://{host}");
        if !path.is_empty() && !path.starts_with('/') {
            out.push('/');
        }
        out.push_str(path);
        out
    };
    let query = get("RawQuery");
    let force_query = mapping
        .get(serde_yaml::Value::String("ForceQuery".to_string()))
        .and_then(|value| value.as_bool())
        .unwrap_or(false);
    if force_query || !query.is_empty() {
        out.push('?');
        out.push_str(query);
    }
    let fragment = get("Fragment");
    if !fragment.is_empty() {
        out.push('#');
        out.push_str(fragment);
    }
    out
}

fn decode_go_time(value: &serde_yaml::Value) -> String {
    match value {
        serde_yaml::Value::String(raw) => {
            if raw == "0" {
                return String::new();
            }
            raw.clone()
        }
        _ => String::new(),
    }
}

fn decode_string_list(value: &serde_yaml::Value) -> Result<Value, String> {
    if let Some(sequence) = value.as_sequence() {
        return Ok(Value::StringList(
            sequence.iter().map(yaml_to_go_string).collect(),
        ));
    }
    let raw = yaml_to_go_string(value);
    if raw.is_empty() {
        return Ok(Value::StringList(Vec::new()));
    }
    Ok(Value::StringList(
        raw.split(',').map(str::to_string).collect(),
    ))
}

fn decode_duration_list(value: &serde_yaml::Value) -> Result<Value, String> {
    if let Some(sequence) = value.as_sequence() {
        let mut values = Vec::with_capacity(sequence.len());
        for item in sequence {
            match decode_duration_value(item)? {
                Value::Duration(nanos) => values.push(nanos),
                _ => return Err("failed to decode duration list".to_string()),
            }
        }
        return Ok(Value::DurationList(values));
    }
    let raw = yaml_to_go_string(value);
    if raw.is_empty() {
        return Ok(Value::DurationList(Vec::new()));
    }
    let mut values = Vec::new();
    for item in raw.split(',') {
        match mimir_config::parse_go_duration(item) {
            Ok(nanos) => values.push(nanos),
            Err(err) => return Err(err.to_string()),
        }
    }
    Ok(Value::DurationList(values))
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InspectedConfig {
    #[serde(flatten)]
    pub entries: BTreeMap<String, InspectedEntry>,
}

fn load_descriptor(json: &str) -> InspectedEntry {
    let root: serde_json::Value = match serde_json::from_str(json) {
        Ok(value) => value,
        Err(err) => panic!("invalid embedded config descriptor: {err}"),
    };
    entry_from_json(&root)
}

fn entry_from_json(json: &serde_json::Value) -> InspectedEntry {
    let mut entry = InspectedEntry {
        kind: EntryKind::parse(
            json.get("kind")
                .and_then(|value| value.as_str())
                .unwrap_or(""),
        ),
        name: json
            .get("name")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .to_string(),
        required: json
            .get("required")
            .and_then(|value| value.as_bool())
            .unwrap_or(false),
        desc: json
            .get("desc")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .to_string(),
        block_flags_prefix: json
            .get("blockFlagsPrefix")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .to_string(),
        block_flags_prefixes: json
            .get("blockFlagsPrefixes")
            .and_then(|value| value.as_array())
            .map(|values| {
                values
                    .iter()
                    .filter_map(|value| value.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        field_flag: json
            .get("fieldFlag")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .to_string(),
        field_type: json
            .get("fieldType")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .to_string(),
        field_category: json
            .get("fieldCategory")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .to_string(),
        ..InspectedEntry::default()
    };
    entry.block_entries = json
        .get("blockEntries")
        .and_then(|value| value.as_array())
        .map(|values| values.iter().map(entry_from_json).collect())
        .unwrap_or_default();
    if let Some(element) = json.get("fieldElement") {
        if !element.is_null() {
            entry.field_element = Some(Box::new(entry_from_json(element)));
        }
    }
    if let Some(field_value) = json.get("fieldValue") {
        if !field_value.is_null() {
            entry.field_value = entry
                .decode_value(&json_to_yaml(field_value))
                .unwrap_or_default();
        }
    }
    if let Some(default_value) = json.get("fieldDefaultValue") {
        if !default_value.is_null() {
            entry.field_default_value = entry
                .decode_value(&json_to_yaml(default_value))
                .unwrap_or_default();
        }
    }
    entry
}

fn json_to_yaml(value: &serde_json::Value) -> serde_yaml::Value {
    match value {
        serde_json::Value::Null => serde_yaml::Value::Null,
        serde_json::Value::Bool(value) => serde_yaml::Value::Bool(*value),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                serde_yaml::Value::Number(value.into())
            } else if let Some(value) = value.as_u64() {
                serde_yaml::Value::Number(value.into())
            } else if let Some(value) = value.as_f64() {
                serde_yaml::Value::Number(serde_yaml::Number::from(value))
            } else {
                serde_yaml::Value::Null
            }
        }
        serde_json::Value::String(value) => serde_yaml::Value::String(value.clone()),
        serde_json::Value::Array(values) => {
            serde_yaml::Value::Sequence(values.iter().map(json_to_yaml).collect())
        }
        serde_json::Value::Object(values) => {
            let mut mapping = serde_yaml::Mapping::new();
            for (key, value) in values {
                mapping.insert(serde_yaml::Value::String(key.clone()), json_to_yaml(value));
            }
            serde_yaml::Value::Mapping(mapping)
        }
    }
}

fn with_not_in_yaml(mut cfg: InspectedEntry, flags_only: InspectedEntry) -> InspectedEntry {
    cfg.block_entries.push(InspectedEntry {
        kind: EntryKind::Block,
        name: NOT_IN_YAML.to_string(),
        desc: "Flags not available in YAML file.".to_string(),
        block_entries: flags_only.block_entries,
        ..InspectedEntry::default()
    });
    cfg
}

pub fn default_mimir_config() -> InspectedEntry {
    with_not_in_yaml(
        load_descriptor(include_str!("descriptors/mimir-v2.6.0.json")),
        load_descriptor(include_str!("descriptors/mimir-v2.6.0-flags-only.json")),
    )
}

pub fn default_cortex_config() -> InspectedEntry {
    with_not_in_yaml(
        load_descriptor(include_str!("descriptors/cortex-v1.11.0.json")),
        load_descriptor(include_str!("descriptors/cortex-v1.11.0-flags-only.json")),
    )
}

pub fn default_gem_170_config() -> InspectedEntry {
    with_not_in_yaml(
        load_descriptor(include_str!("descriptors/gem-v1.7.0.json")),
        load_descriptor(include_str!("descriptors/gem-v1.7.0-flags-only.json")),
    )
}

pub fn default_gem_config() -> InspectedEntry {
    with_not_in_yaml(
        load_descriptor(include_str!("descriptors/gem-v2.6.0.json")),
        load_descriptor(include_str!("descriptors/gem-v2.6.0-flags-only.json")),
    )
}

pub fn inspect_config(config: &InspectedEntry) -> Result<InspectedConfig, String> {
    let mut entries = BTreeMap::new();
    entries.insert("".to_string(), config.clone());
    Ok(InspectedConfig { entries })
}

/// Builds an inspected config from a serializable struct.
///
/// The Go implementation uses reflection to inspect arbitrary structs. Rust
/// tests use this helper with serde's equivalent struct metadata (including
/// `skip` and `flatten`) and then exercise the same path-based API.
pub fn inspect_config_from_serializable<T: Serialize>(value: &T) -> Result<InspectedEntry, String> {
    let yaml = serde_yaml::to_value(value).map_err(|err| err.to_string())?;
    Ok(inspected_entry_from_yaml("", &yaml))
}

fn inspected_entry_from_yaml(name: &str, value: &serde_yaml::Value) -> InspectedEntry {
    if let Some(mapping) = value.as_mapping() {
        let mut block = InspectedEntry::new_block(name);
        for (key, value) in mapping {
            if let Some(key) = key.as_str() {
                block
                    .block_entries
                    .push(inspected_entry_from_yaml(key, value));
            }
        }
        return block;
    }

    let (field_type, field_value) = match value {
        serde_yaml::Value::Bool(value) => ("boolean", Value::Bool(*value)),
        serde_yaml::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                ("int", Value::Int(value))
            } else if let Some(value) = value.as_f64() {
                ("float", Value::Float(value))
            } else {
                ("unknown", Value::Unset)
            }
        }
        serde_yaml::Value::String(value) => ("string", Value::String(value.clone())),
        serde_yaml::Value::Sequence(values) => (
            "list of strings",
            Value::StringList(values.iter().map(yaml_to_go_string).collect()),
        ),
        _ => ("string", Value::Unset),
    };
    InspectedEntry {
        kind: EntryKind::Field,
        name: name.to_string(),
        field_type: field_type.to_string(),
        field_value: field_value.clone(),
        field_default_value: field_value,
        ..InspectedEntry::default()
    }
}

pub fn decode_json_to_yaml(value: &serde_json::Value) -> serde_yaml::Value {
    json_to_yaml(value)
}

pub fn run(_args: Vec<String>) -> Result<(), String> {
    Ok(())
}
