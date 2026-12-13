//! Request context values used by the ruler query path.
//!
//! Ported from the prometheus rule origin context and Mimir's query consistency
//! and tenant federation context helpers.

use std::time::Duration;

pub const READ_CONSISTENCY_STRONG: &str = "strong";
pub const READ_CONSISTENCY_EVENTUAL: &str = "eventual";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadConsistencyLevel {
    Strong,
    Eventual,
}

impl ReadConsistencyLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strong => READ_CONSISTENCY_STRONG,
            Self::Eventual => READ_CONSISTENCY_EVENTUAL,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            READ_CONSISTENCY_STRONG => Some(Self::Strong),
            READ_CONSISTENCY_EVENTUAL => Some(Self::Eventual),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleGroupOrigin {
    pub file: String,
    pub name: String,
}

impl RuleGroupOrigin {
    pub fn namespace_from_rule_file(&self) -> Option<String> {
        if self.file.is_empty() {
            return None;
        }
        let base = std::path::Path::new(&self.file)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())?;
        crate::mapper::path_unescape(&base).ok()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryContext {
    pub tenant_id: Option<String>,
    pub rule_detail: RuleDetail,
    pub rule_group: Option<RuleGroupOrigin>,
    pub read_consistency: Option<ReadConsistencyLevel>,
    pub read_consistency_max_delay: Option<Duration>,
    pub source_tenants: Vec<String>,
}

impl QueryContext {
    pub fn with_rule_detail(mut self, detail: RuleDetail) -> Self {
        self.rule_detail = detail;
        self
    }

    pub fn with_rule_group(mut self, group: RuleGroupOrigin) -> Self {
        self.rule_group = Some(group);
        self
    }

    pub fn with_read_consistency(mut self, level: ReadConsistencyLevel) -> Self {
        self.read_consistency = Some(level);
        self
    }

    pub fn with_read_consistency_max_delay(mut self, delay: Duration) -> Self {
        self.read_consistency_max_delay = Some(delay);
        self
    }

    pub fn with_tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant.into());
        self
    }

    pub fn with_source_tenants(mut self, tenants: Vec<String>) -> Self {
        self.source_tenants = tenants;
        self
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleDetail {
    pub name: String,
    pub kind: String,
    pub no_dependency_rules: bool,
}

impl RuleDetail {
    pub fn new(name: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: kind.into(),
            no_dependency_rules: false,
        }
    }
}
