//! Ported from github.com/grafana/mimir/pkg/mimirtool/client/rules.go.

use std::collections::BTreeMap;

use crate::client::client::{path_escape, ClientError, MimirClient};
use crate::rules::parser::RuleNamespace;
use crate::rules::rwrulefmt::RuleGroup;

impl crate::rules::compare::RuleChangeClient for MimirClient {
    fn create_rule_group(&self, namespace: &str, group: &RuleGroup) -> Result<(), String> {
        MimirClient::create_rule_group(self, namespace, group).map_err(String::from)
    }

    fn delete_rule_group(&self, namespace: &str, group: &str) -> Result<(), String> {
        MimirClient::delete_rule_group(self, namespace, group).map_err(String::from)
    }
}

impl MimirClient {
    pub fn create_rule_group(&self, namespace: &str, group: &RuleGroup) -> Result<(), ClientError> {
        let path = format!("{}/{}", self.api_path, path_escape(namespace));
        let body = crate::rules::rwrulefmt::marshal_rule_group(group)?;
        self.do_request(reqwest::Method::POST, &path, Some(body.into_bytes()))?;
        Ok(())
    }

    pub fn delete_rule_group(&self, namespace: &str, group: &str) -> Result<(), ClientError> {
        let path = format!(
            "{}/{}/{}",
            self.api_path,
            path_escape(namespace),
            path_escape(group)
        );
        self.do_request(reqwest::Method::DELETE, &path, None)
            .map(|_| ())
    }

    pub fn get_rule_group(&self, namespace: &str, group: &str) -> Result<RuleGroup, ClientError> {
        let path = format!(
            "{}/{}/{}",
            self.api_path,
            path_escape(namespace),
            path_escape(group)
        );
        println!("{path}");
        let response = self.do_request(reqwest::Method::GET, &path, None)?;
        let text = response.text().map_err(|err| err.to_string())?;
        serde_yaml::from_str(&text).map_err(|err| {
            self.logger.debug(
                "failed to unmarshal rule group from response",
                &[("body", text.clone())],
            );
            ClientError::new(format!("unable to unmarshal response: {err}"))
        })
    }

    pub fn list_rules(
        &self,
        namespace: &str,
    ) -> Result<BTreeMap<String, Vec<RuleGroup>>, ClientError> {
        let path = if namespace.is_empty() {
            self.api_path.clone()
        } else {
            format!("{}/{}", self.api_path, namespace)
        };
        let response = self.do_request(reqwest::Method::GET, &path, None)?;
        let text = response.text().map_err(|err| err.to_string())?;
        if namespace.is_empty() {
            serde_yaml::from_str(&text).map_err(|err| ClientError::new(err.to_string()))
        } else {
            let groups: Vec<RuleGroup> =
                serde_yaml::from_str(&text).map_err(|err| err.to_string())?;
            Ok(BTreeMap::from([(namespace.to_string(), groups)]))
        }
    }

    pub fn delete_namespace(&self, namespace: &str) -> Result<(), ClientError> {
        let path = format!("{}/{}", self.api_path, path_escape(namespace));
        self.do_request(reqwest::Method::DELETE, &path, None)
            .map(|_| ())
    }
}

pub fn save_namespace_rule_group(
    namespace: &str,
    groups: &[RuleGroup],
    directory: &str,
) -> Result<(), String> {
    let namespace = sanitize_namespace(namespace);
    let file = std::path::Path::new(directory).join(format!("{namespace}.yaml"));
    let namespace_group = RuleNamespace {
        namespace,
        filepath: file.to_string_lossy().into_owned(),
        groups: groups.to_vec(),
    };
    save(std::slice::from_ref(&namespace_group), true)
}

fn is_disallowed_namespace_char(ch: char) -> bool {
    matches!(ch, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') || (ch as u32) <= 0x1f
}

/// commands/rules.go disallowedNamespaceChars (`[<>:"/\\|?*\x00-\x1F]`): replaced and trimmed only
/// when the namespace contains one of them.
pub fn sanitize_namespace(namespace: &str) -> String {
    if !namespace.chars().any(is_disallowed_namespace_char) {
        return namespace.to_string();
    }
    namespace
        .chars()
        .map(|ch| {
            if is_disallowed_namespace_char(ch) {
                '_'
            } else {
                ch
            }
        })
        .collect::<String>()
        .trim()
        .to_string()
}

pub fn save(namespaces: &[RuleNamespace], in_place: bool) -> Result<(), String> {
    for namespace in namespaces {
        let yaml = crate::rules::rwrulefmt::marshal_namespace_yaml(namespace)?;
        let path = if in_place {
            namespace.filepath.clone()
        } else {
            format!("{}.result", namespace.filepath)
        };
        std::fs::write(path, yaml).map_err(|err| err.to_string())?;
    }
    Ok(())
}
