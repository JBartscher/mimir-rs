//! Mimir ruler: rule storage, evaluation, notification, and HTTP/gRPC APIs.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler.

pub mod api;
pub mod config;
pub mod engine;
pub mod manager;
pub mod mapper;
pub mod model;
pub mod notifier;
pub mod pusher;
pub mod query;
pub mod query_utils;
pub mod ring;
pub mod ruler;
pub mod rulespb;
pub mod rulestore;
pub mod scheduler;
pub mod service_discovery;
pub mod test_support;
#[cfg(test)]
mod tests;

pub use config::Config;
pub use engine::{
    AlertState, AlertingRule, EvaluationResult, RecordingRule, Rule, RuleGroup, RuleState,
};
pub use model::{RuleGroupDescExt, RuleGroupListExt};
pub use query::{QueryResult, RulePusher, RuleQueryStats, RuleQueryable};
pub use ruler::Ruler;
pub use rulestore::RuleStore;
