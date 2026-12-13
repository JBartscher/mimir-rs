//! Rule storage interfaces.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulestore/store.go.

use std::collections::HashMap;

use async_trait::async_trait;
use mimir_proto::rulespb::RuleGroupDesc;
use thiserror::Error;

pub mod bucketclient;
pub mod config;
pub mod local;
pub mod store;

pub use bucketclient::{BucketRuleStore, LocalBucket};
pub use config::{Config, LocalStoreConfig};
pub use local::Client as LocalClient;
pub use store::{err_group_namespace_not_found, err_group_not_found, err_user_not_found};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Options {
    pub disable_cache: bool,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RuleStoreError {
    #[error("group does not exist")]
    GroupNotFound,
    #[error("group namespace does not exist")]
    NamespaceNotFound,
    #[error("no rule groups found for user")]
    UserNotFound,
    #[error("invalid rule group object key")]
    InvalidRuleGroupKey,
    #[error("empty user")]
    EmptyUser,
    #[error("empty namespace")]
    EmptyNamespace,
    #[error("empty group name")]
    EmptyGroupName,
    #[error("{0}")]
    Other(String),
}

impl From<String> for RuleStoreError {
    fn from(value: String) -> Self {
        Self::Other(value)
    }
}

impl From<&str> for RuleStoreError {
    fn from(value: &str) -> Self {
        Self::Other(value.to_string())
    }
}

#[async_trait]
pub trait RuleStore: Send + Sync {
    async fn list_all_users(&self, opts: Options) -> Result<Vec<String>, RuleStoreError>;
    async fn list_rule_groups_for_user_and_namespace(
        &self,
        user: &str,
        namespace: &str,
        opts: Options,
    ) -> Result<Vec<RuleGroupDesc>, RuleStoreError>;
    async fn load_rule_groups(
        &self,
        groups: &mut HashMap<String, Vec<RuleGroupDesc>>,
        opts: Options,
    ) -> Result<Vec<RuleGroupDesc>, RuleStoreError>;
    async fn get_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
        opts: Options,
    ) -> Result<RuleGroupDesc, RuleStoreError>;
    async fn set_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &RuleGroupDesc,
    ) -> Result<(), RuleStoreError>;
    async fn delete_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
    ) -> Result<(), RuleStoreError>;
    async fn delete_namespace(&self, user: &str, namespace: &str) -> Result<(), RuleStoreError>;
}

pub fn group_key(user: &str, namespace: &str, group: &str) -> String {
    format!("{user}{}{namespace}{}{group}", '\0', '\0')
}
