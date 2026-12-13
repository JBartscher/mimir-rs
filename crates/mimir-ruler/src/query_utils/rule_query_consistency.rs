//! Read-consistency helpers for rule evaluation queries.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rule_query_consistency.go.

use std::time::Duration;

use mimir_promql::engine::storage::SeriesSet;
use mimir_promql::engine::storage::{Querier, SelectHints};
use mimir_promql::engine::Queryable;
use mimir_tsdb::labels::METRIC_NAME;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

pub const ALERT_FOR_STATE_METRIC_NAME: &str = "ALERTS_FOR_STATE";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadConsistency {
    pub level: Option<crate::query_utils::ReadConsistencyLevel>,
    pub max_delay: Option<Duration>,
}

pub fn wrap_query_func_with_read_consistency<F>(
    ctx: &crate::query_utils::QueryContext,
    max_delay: Duration,
    query: F,
) -> Result<mimir_promql::engine::Vector, String>
where
    F: FnOnce(&crate::query_utils::QueryContext) -> Result<mimir_promql::engine::Vector, String>,
{
    let mut ctx = ctx.clone();
    if !ctx.rule_detail.no_dependency_rules {
        ctx.read_consistency = Some(crate::query_utils::ReadConsistencyLevel::Strong);
    } else if max_delay > Duration::ZERO {
        ctx.read_consistency_max_delay = Some(max_delay);
    }
    query(&ctx)
}

pub fn is_querying_alerts_for_state_metric(metric_name: &str, matchers: &[LabelMatcher]) -> bool {
    if metric_name == ALERT_FOR_STATE_METRIC_NAME {
        return true;
    }
    matchers
        .iter()
        .any(|matcher| matcher.name == METRIC_NAME && matcher.matches(ALERT_FOR_STATE_METRIC_NAME))
}

pub fn force_strong_read_consistency_if_querying_alerts_for_state_metric(
    ctx: &crate::query_utils::QueryContext,
    matchers: &[LabelMatcher],
) -> crate::query_utils::QueryContext {
    if is_querying_alerts_for_state_metric("", matchers) {
        let mut ctx = ctx.clone();
        ctx.read_consistency = Some(crate::query_utils::ReadConsistencyLevel::Strong);
        return ctx;
    }
    ctx.clone()
}

pub struct ReadConsistencyQueryable<Q> {
    inner: Q,
}

impl<Q> ReadConsistencyQueryable<Q> {
    pub fn new(inner: Q) -> Self {
        Self { inner }
    }
}

pub fn wrap_queryable_with_read_consistency<Q>(queryable: Q) -> ReadConsistencyQueryable<Q> {
    ReadConsistencyQueryable::new(queryable)
}

impl<Q: Queryable> Queryable for ReadConsistencyQueryable<Q> {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(ReadConsistencyQuerier {
            inner: self.inner.querier(mint, maxt)?,
        }))
    }
}

pub struct ReadConsistencyQuerier {
    inner: Box<dyn Querier>,
}

impl Querier for ReadConsistencyQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        self.inner.select(sort_series, matchers)
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.inner.select_with_hints(sort_series, hints, matchers)
    }

    fn label_values(&self, name: &str, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        self.inner.label_values(name, matchers)
    }

    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        self.inner.label_names(matchers)
    }

    fn close(&self) {
        self.inner.close();
    }
}

pub fn parse_read_consistency_level(
    value: &str,
) -> Option<crate::query_utils::ReadConsistencyLevel> {
    match value {
        "strong" => Some(crate::query_utils::ReadConsistencyLevel::Strong),
        "eventual" => Some(crate::query_utils::ReadConsistencyLevel::Eventual),
        _ => None,
    }
}

pub fn is_alerts_for_state_matcher(matcher: &LabelMatcher) -> bool {
    matcher.name == METRIC_NAME && matcher.match_type != MatchType::RegexNotMatch
}
