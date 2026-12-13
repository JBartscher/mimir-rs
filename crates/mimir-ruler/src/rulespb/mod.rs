//! Rule protobuf conversion and the local/bucket rule group model.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulespb.

pub mod compat;

pub use compat::{from_proto, to_proto, Rule, RuleGroup, RuleGroupList};
pub use mimir_proto::rulespb::{FormattedRule, FormattedRuleGroup, RuleDesc, RuleGroupDesc};
