//! Rule store compatibility helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulestore/store.go.

pub use super::{Options as RuleStoreOptions, Options, RuleStore, RuleStoreError};

pub type Result<T> = std::result::Result<T, RuleStoreError>;

pub fn err_group_not_found() -> RuleStoreError {
    RuleStoreError::GroupNotFound
}

pub fn err_group_namespace_not_found() -> RuleStoreError {
    RuleStoreError::NamespaceNotFound
}

pub fn err_user_not_found() -> RuleStoreError {
    RuleStoreError::UserNotFound
}
