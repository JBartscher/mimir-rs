//! Maps rule groups to a per-tenant directory tree for the rule manager.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/mapper.go.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};

use mimir_proto::rulespb::FormattedRuleGroup;

use crate::model::{format_rule_groups, parse_rule_group};

const GO_PATH_SEGMENT_ENCODE: &percent_encoding::AsciiSet = &percent_encoding::CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'<')
    .add(b'>')
    .add(b'#')
    .add(b'?')
    .add(b'{')
    .add(b'}')
    .add(b'/')
    .add(b'%');

pub fn path_escape(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, GO_PATH_SEGMENT_ENCODE).to_string()
}

/// url.PathUnescape.
pub fn path_unescape(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let escape = value
                .get(i..(i + 3).min(value.len()))
                .unwrap_or(&value[i..]);
            let decoded = value
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .filter(|_| {
                    escape.len() == 3 && escape[1..].bytes().all(|b| b.is_ascii_hexdigit())
                });
            match decoded {
                Some(b) => out.push(b),
                None => return Err(format!("invalid URL escape {escape:?}")),
            }
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

#[derive(Clone, Debug)]
pub struct RuleMapper {
    pub path: PathBuf,
}

impl RuleMapper {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        let mapper = Self { path: path.into() };
        mapper.cleanup();
        mapper
    }

    pub fn cleanup_user(&self, user: &str) {
        let path = self.path.join(user);
        let _ = std::fs::remove_dir_all(path);
    }

    pub fn cleanup(&self) {
        if let Ok(entries) = std::fs::read_dir(&self.path) {
            for entry in entries.flatten() {
                if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                    let _ = std::fs::remove_dir_all(entry.path());
                }
            }
        }
    }

    pub fn users(&self) -> io::Result<Vec<String>> {
        match std::fs::read_dir(&self.path) {
            Ok(entries) => {
                let mut users = Vec::new();
                for entry in entries {
                    let entry = entry?;
                    if entry.file_type()?.is_dir() {
                        users.push(entry.file_name().to_string_lossy().into_owned());
                    }
                }
                users.sort();
                Ok(users)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    /// The on-disk rule file for a namespace: `<path>/<user>/<url.PathEscape(namespace)>`.
    pub fn file_for(&self, user: &str, namespace: &str) -> String {
        self.path
            .join(user)
            .join(path_escape(namespace))
            .to_string_lossy()
            .into_owned()
    }

    pub fn map_rules(
        &self,
        user: &str,
        rules: &[FormattedRuleGroup],
    ) -> io::Result<(bool, Vec<String>)> {
        let path = self.path.join(user);
        std::fs::create_dir_all(&path)?;
        let mut updated = false;
        let mut files = Vec::new();
        let mut by_namespace: BTreeMap<&str, Vec<FormattedRuleGroup>> = BTreeMap::new();
        for group in rules {
            by_namespace
                .entry(group.namespace.as_str())
                .or_default()
                .push(group.clone());
        }
        for (namespace, groups) in by_namespace {
            let encoded = path_escape(namespace);
            let full = path.join(encoded);
            let file_updated = write_rule_groups(&groups, &full)?;
            files.push(full.to_string_lossy().into_owned());
            updated |= file_updated;
        }
        if let Ok(entries) = std::fs::read_dir(&path) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                let decoded = match path_unescape(&name) {
                    Ok(decoded) => decoded,
                    Err(_) => continue,
                };
                if !rules.iter().any(|group| group.namespace == decoded) {
                    let _ = std::fs::remove_file(entry.path());
                    updated = true;
                }
            }
        }
        Ok((updated, files))
    }

    pub fn load_rule_groups_from_file(
        &self,
        file: &str,
    ) -> Result<Vec<FormattedRuleGroup>, String> {
        let content = std::fs::read_to_string(file).map_err(|e| e.to_string())?;
        parse_rule_groups_file(&content)
    }
}

pub fn clean_rule_group_exprs(groups: &[FormattedRuleGroup]) -> Vec<FormattedRuleGroup> {
    groups
        .iter()
        .map(|group| {
            let mut group = group.clone();
            for rule in &mut group.rules {
                rule.expr = rule.expr.trim().to_string();
            }
            group
        })
        .collect()
}

fn write_rule_groups(groups: &[FormattedRuleGroup], path: &Path) -> io::Result<bool> {
    let mut groups = clean_rule_group_exprs(groups);
    groups.sort_by(|a, b| b.name.cmp(&a.name));
    let data = format_rule_groups(&groups);
    if let Ok(current) = std::fs::read(path) {
        if current == data.as_bytes() {
            return Ok(false);
        }
    }
    std::fs::write(path, data)?;
    Ok(true)
}

pub fn parse_rule_groups_file(content: &str) -> Result<Vec<FormattedRuleGroup>, String> {
    let value: serde_yaml::Value = serde_yaml::from_str(content).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    if let Some(groups) = value.get("groups").and_then(|v| v.as_sequence()) {
        for group in groups {
            let yaml = serde_yaml::to_string(group).map_err(|e| e.to_string())?;
            out.push(parse_rule_group(&yaml).map_err(|e| e.to_string())?.group);
        }
    }
    Ok(out)
}

pub fn rules_by_namespace(
    groups: &[FormattedRuleGroup],
) -> BTreeMap<String, Vec<FormattedRuleGroup>> {
    let mut out = BTreeMap::new();
    for group in groups {
        out.entry(group.namespace.clone())
            .or_insert_with(Vec::new)
            .push(group.clone());
    }
    out
}

pub fn group_files(groups: &[FormattedRuleGroup]) -> HashMap<String, Vec<FormattedRuleGroup>> {
    let mut out = HashMap::new();
    for group in groups {
        out.entry(group.namespace.clone())
            .or_insert_with(Vec::new)
            .push(group.clone());
    }
    out
}
