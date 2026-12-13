//! Local filesystem rule store.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulestore/local/local.go.
//!
//! The client expects rules at cfg.directory / userID / namespace. Unlike the
//! bucket store it loads rules in its list methods and does not support
//! mutations.

use std::path::{Path, PathBuf};

use async_trait::async_trait;

use crate::rulespb::{to_proto, RuleGroupDesc};
use crate::rulestore::{Options, RuleStore, RuleStoreError};

pub mod rulefmt;

pub type Result<T> = std::result::Result<T, RuleStoreError>;

#[derive(Clone, Debug)]
pub struct LocalStoreConfig {
    pub directory: String,
}

impl LocalStoreConfig {
    pub fn new(directory: impl Into<String>) -> Self {
        Self {
            directory: directory.into(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Client {
    cfg: LocalStoreConfig,
}

pub type LocalClient = Client;

impl Client {
    /// Ported from NewLocalRulesClient.
    pub fn new(cfg: LocalStoreConfig) -> Result<Self> {
        if cfg.directory.is_empty() {
            return Err(RuleStoreError::Other(
                "directory required for local rules config".to_string(),
            ));
        }
        Ok(Self { cfg })
    }

    fn root(&self) -> PathBuf {
        PathBuf::from(&self.cfg.directory)
    }

    fn is_dir_or_symlink_to_dir(path: &Path, file_type: &std::fs::FileType) -> Result<bool> {
        if file_type.is_dir() {
            return Ok(true);
        }
        if file_type.is_symlink() {
            let metadata = std::fs::metadata(path).map_err(|e| {
                RuleStoreError::Other(format!("unable to stat rule file {}: {e}", path.display()))
            })?;
            return Ok(metadata.is_dir());
        }
        Ok(false)
    }

    fn load_raw_rules_groups_for_user_and_namespace(
        &self,
        user_id: &str,
        namespace: &str,
    ) -> Result<rulefmt::RuleGroups> {
        let filename = self.root().join(user_id).join(namespace);
        let (groups, errs) = rulefmt::parse_file(&filename, false);
        if let Some(first) = errs.into_iter().next() {
            return Err(RuleStoreError::Other(format!(
                "error parsing {}: {first}",
                filename.display()
            )));
        }
        Ok(groups.unwrap_or_default())
    }

    async fn load_all_rules_groups_for_user(&self, user_id: &str) -> Result<Vec<RuleGroupDesc>> {
        let mut list = Vec::new();
        let root = self.root().join(user_id);
        let entries = std::fs::read_dir(&root).map_err(|e| {
            RuleStoreError::Other(format!("unable to read rule dir {}: {e}", root.display()))
        })?;

        let mut namespaces: Vec<String> = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| {
                RuleStoreError::Other(format!("unable to read rule dir {}: {e}", root.display()))
            })?;
            let file_type = entry.file_type().map_err(|e| {
                RuleStoreError::Other(format!(
                    "unable to stat rule file {}: {e}",
                    entry.path().display()
                ))
            })?;
            let namespace = entry.file_name().to_string_lossy().into_owned();
            if Self::is_dir_or_symlink_to_dir(&entry.path(), &file_type)? {
                continue;
            }
            namespaces.push(namespace);
        }
        // os.ReadDir returns entries sorted by filename.
        namespaces.sort();

        for namespace in namespaces {
            let rulegroups =
                self.load_raw_rules_groups_for_user_and_namespace(user_id, &namespace)?;
            for group in &rulegroups.groups {
                list.push(to_proto(user_id, &namespace, group));
            }
        }
        Ok(list)
    }
}

#[async_trait]
impl RuleStore for Client {
    async fn list_all_users(&self, _opts: Options) -> Result<Vec<String>> {
        let root = self.root();
        let entries = std::fs::read_dir(&root).map_err(|e| {
            RuleStoreError::Other(format!("unable to read dir {}: {e}", root.display()))
        })?;

        let mut result = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| {
                RuleStoreError::Other(format!("unable to read dir {}: {e}", root.display()))
            })?;
            // Keep the original name even when resolving a symlink.
            let user = entry.file_name().to_string_lossy().into_owned();
            let file_type = entry.file_type().map_err(|e| {
                RuleStoreError::Other(format!(
                    "unable to stat rule file {}: {e}",
                    entry.path().display()
                ))
            })?;
            if Self::is_dir_or_symlink_to_dir(&entry.path(), &file_type)? {
                result.push(user);
            }
        }
        // os.ReadDir returns entries sorted by filename.
        result.sort();
        Ok(result)
    }

    /// Ported from ListRuleGroupsForUserAndNamespace. This client loads rules
    /// in the list call itself.
    async fn list_rule_groups_for_user_and_namespace(
        &self,
        user_id: &str,
        namespace: &str,
        _opts: Options,
    ) -> Result<Vec<RuleGroupDesc>> {
        if namespace.is_empty() {
            return self.load_all_rules_groups_for_user(user_id).await;
        }
        let rulegroups = self
            .load_raw_rules_groups_for_user_and_namespace(user_id, namespace)
            .map_err(|e| {
                RuleStoreError::Other(format!(
                    "failed to load rule group for user {user_id} and namespace {namespace}: {e}"
                ))
            })?;
        let mut list = Vec::new();
        for group in &rulegroups.groups {
            list.push(to_proto(user_id, namespace, group));
        }
        Ok(list)
    }

    async fn load_rule_groups(
        &self,
        _groups_to_load: &mut std::collections::HashMap<String, Vec<RuleGroupDesc>>,
        _opts: Options,
    ) -> Result<Vec<RuleGroupDesc>> {
        // Rules were already loaded by the list methods.
        Ok(Vec::new())
    }

    async fn get_rule_group(
        &self,
        user_id: &str,
        namespace: &str,
        group: &str,
        _opts: Options,
    ) -> Result<RuleGroupDesc> {
        if namespace.is_empty() {
            return Err(RuleStoreError::Other("empty namespace".to_string()));
        }
        let rulegroups = self
            .load_raw_rules_groups_for_user_and_namespace(user_id, namespace)
            .map_err(|e| {
                RuleStoreError::Other(format!(
                    "failed to load rule group for user {user_id} and namespace {namespace}: {e}"
                ))
            })?;
        for candidate in &rulegroups.groups {
            if candidate.name == group {
                return Ok(to_proto(user_id, namespace, candidate));
            }
        }
        Err(RuleStoreError::GroupNotFound)
    }

    async fn set_rule_group(
        &self,
        _user_id: &str,
        _namespace: &str,
        _group: &RuleGroupDesc,
    ) -> Result<()> {
        Err(RuleStoreError::Other(
            "SetRuleGroup unsupported in rule local store".to_string(),
        ))
    }

    async fn delete_rule_group(
        &self,
        _user_id: &str,
        _namespace: &str,
        _group: &str,
    ) -> Result<()> {
        Err(RuleStoreError::Other(
            "DeleteRuleGroup unsupported in rule local store".to_string(),
        ))
    }

    async fn delete_namespace(&self, _user_id: &str, _namespace: &str) -> Result<()> {
        Err(RuleStoreError::Other(
            "DeleteNamespace unsupported in rule local store".to_string(),
        ))
    }
}

pub fn new_local_rules_client(cfg: LocalStoreConfig) -> Result<Client> {
    Client::new(cfg)
}
