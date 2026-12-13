//! Tenant/item allow- and deny-list.
//!
//! Ported from github.com/grafana/mimir/pkg/util/allow_list.go

use std::collections::HashSet;

/// Default value (nil) allows all. If enabled is non-empty only listed items
/// are allowed; disabled items are always rejected.
#[derive(Debug, Clone, Default)]
pub struct AllowList {
    enabled: HashSet<String>,
    disabled: HashSet<String>,
}

impl AllowList {
    pub fn new(enabled: &[String], disabled: &[String]) -> Self {
        Self {
            enabled: enabled.iter().cloned().collect(),
            disabled: disabled.iter().cloned().collect(),
        }
    }

    /// Returns true when self is None (Go nil pointer semantics).
    pub fn is_allowed(this: Option<&Self>, item: &str) -> bool {
        let Some(this) = this else {
            return true;
        };
        if !this.enabled.is_empty() && !this.enabled.contains(item) {
            return false;
        }
        if this.disabled.contains(item) {
            return false;
        }
        true
    }
}
