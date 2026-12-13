//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/subquery_spin_off_wrapper.go.

use std::time::Duration;

use mimir_promql::{Expr, ItemType, MatrixSelector, VectorSelector};
use mimir_tsdb::labels::METRIC_NAME;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use super::astmapper::matcher;
use super::subquery_spin_off::{
    DOWNSTREAM_QUERY_LABEL_NAME, DOWNSTREAM_QUERY_METRIC_NAME, SUBQUERY_METRIC_NAME,
    SUBQUERY_OFFSET_LABEL_NAME, SUBQUERY_QUERY_LABEL_NAME, SUBQUERY_RANGE_LABEL_NAME,
    SUBQUERY_STEP_LABEL_NAME,
};

pub trait SubquerySpinOffWrapper {
    fn wrap_downstream_query(&self, expr: &Expr) -> Result<Expr, String>;
    fn wrap_subquery(
        &self,
        subquery: &mimir_promql::SubqueryExpr,
        step: Duration,
    ) -> Result<Expr, String>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SelectorSubquerySpinOffWrapper;

pub static SELECTOR_SUBQUERY_SPIN_OFF_WRAPPER: SelectorSubquerySpinOffWrapper =
    SelectorSubquerySpinOffWrapper;

impl SelectorSubquerySpinOffWrapper {
    pub fn new() -> Self {
        Self
    }
}

impl SubquerySpinOffWrapper for SelectorSubquerySpinOffWrapper {
    fn wrap_downstream_query(&self, expr: &Expr) -> Result<Expr, String> {
        Ok(Expr::VectorSelector(Box::new(VectorSelector {
            name: DOWNSTREAM_QUERY_METRIC_NAME.to_string(),
            label_matchers: vec![
                matcher(METRIC_NAME, DOWNSTREAM_QUERY_METRIC_NAME)?,
                matcher(DOWNSTREAM_QUERY_LABEL_NAME, &expr.to_string())?,
            ],
            ..vector_selector_defaults()
        })))
    }

    fn wrap_subquery(
        &self,
        subquery: &mimir_promql::SubqueryExpr,
        step: Duration,
    ) -> Result<Expr, String> {
        let mut matchers = vec![
            matcher(METRIC_NAME, SUBQUERY_METRIC_NAME)?,
            matcher(SUBQUERY_QUERY_LABEL_NAME, &subquery.expr.to_string())?,
            matcher(
                SUBQUERY_RANGE_LABEL_NAME,
                &format_go_duration(subquery.range_ns),
            )?,
            matcher(
                SUBQUERY_STEP_LABEL_NAME,
                &format_go_duration(step.as_nanos() as i64),
            )?,
        ];
        let mut original_offset_ns = 0;
        if subquery.original_offset_ns != 0 {
            matchers.push(matcher(
                SUBQUERY_OFFSET_LABEL_NAME,
                &format_go_duration(subquery.original_offset_ns),
            )?);
            original_offset_ns = subquery.original_offset_ns;
        }
        let selector = VectorSelector {
            name: SUBQUERY_METRIC_NAME.to_string(),
            original_offset_ns,
            label_matchers: matchers,
            ..vector_selector_defaults()
        };
        Ok(Expr::MatrixSelector(Box::new(MatrixSelector {
            vector_selector: Box::new(Expr::VectorSelector(Box::new(selector))),
            range_ns: subquery.range_ns,
            range_expr: subquery.range_expr.clone(),
            end_pos: subquery.end_pos,
        })))
    }
}

fn vector_selector_defaults() -> VectorSelector {
    VectorSelector {
        unquoted_utf8_names: false,
        name: String::new(),
        original_offset_ns: 0,
        original_offset_expr: None,
        offset_ns: 0,
        timestamp: None,
        skip_histogram_buckets: false,
        start_or_end: ItemType::Eof,
        label_matchers: Vec::new(),
        bypass_empty_matcher_check: false,
        anchored: false,
        smoothed: false,
        pos_range: Default::default(),
    }
}

/// Go duration string as produced by time.Duration.String().
pub fn format_go_duration(ns: i64) -> String {
    if ns == 0 {
        return "0s".to_string();
    }
    let negative = ns < 0;
    let u = ns.unsigned_abs();
    if u < 1_000_000_000 {
        let (unit, precision, divisor) = if u < 1_000 {
            ("ns", 0usize, 1u64)
        } else if u < 1_000_000 {
            ("µs", 3, 1_000)
        } else {
            ("ms", 6, 1_000_000)
        };
        let mut out = format!("{}", u / divisor);
        if precision > 0 {
            let frac = format!("{:0width$}", u % divisor, width = precision);
            let trimmed = frac.trim_end_matches('0');
            if !trimmed.is_empty() {
                out.push('.');
                out.push_str(trimmed);
            }
        }
        out.push_str(unit);
        return prefix_sign(negative, out);
    }

    let seconds = u / 1_000_000_000;
    let nanos = u % 1_000_000_000;
    let mut out = if nanos > 0 {
        let frac = format!("{:09}", nanos);
        format!("{}.{}s", seconds % 60, frac.trim_end_matches('0'))
    } else {
        format!("{}s", seconds % 60)
    };
    let minutes = seconds / 60;
    if minutes > 0 {
        out = format!("{}m{}", minutes % 60, out);
        let hours = minutes / 60;
        if hours > 0 {
            out = format!("{}h{}", hours, out);
        }
    }
    prefix_sign(negative, out)
}

fn prefix_sign(negative: bool, value: String) -> String {
    if negative {
        format!("-{value}")
    } else {
        value
    }
}

#[allow(dead_code)]
fn matcher_helper(name: &str, value: &str) -> Result<LabelMatcher, String> {
    LabelMatcher::new(MatchType::Equal, name, value).map_err(|e| e.to_string())
}
