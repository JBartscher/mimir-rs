//! Ported from github.com/grafana/mimir/pkg/mimirtool/analyze/ruler.go.

use std::collections::BTreeSet;

use mimir_promql::{inspect, Expr, Parser};

use crate::analyze::types::{sorted_strings, valid_metric_name, MetricsInRuler, RuleGroupMetrics};
use crate::rules::rwrulefmt::RuleGroup;

pub fn parse_metrics_in_rule_group(
    output: &mut MetricsInRuler,
    group: &RuleGroup,
    namespace: &str,
    parser: &mimir_promql::PromQLParser,
) -> Result<(), String> {
    let mut ref_metrics = BTreeSet::new();
    let mut parse_errors = Vec::new();

    for rule in &group.rules {
        match parser.parse_expr(&rule.expr) {
            (_, Err(err)) => {
                parse_errors.push(format!("query={}: {err}", rule.expr));
            }
            (Some(expr), Ok(())) => {
                inspect(&expr, |node, _| {
                    if let Expr::VectorSelector(selector) = node {
                        if !selector.name.is_empty() {
                            ref_metrics.insert(selector.name.clone());
                        } else {
                            for matcher in &selector.label_matchers {
                                if matcher.name == mimir_promql::labels::METRIC_NAME
                                    && valid_metric_name(&matcher.value)
                                {
                                    ref_metrics.insert(matcher.value.clone());
                                    break;
                                }
                            }
                        }
                    }
                    Ok(())
                });
            }
            (None, Ok(())) => {}
        }
    }

    for metric in &ref_metrics {
        if !metric.is_empty() {
            output.overall_metrics.insert(metric.clone());
        }
    }
    let metrics = if ref_metrics.is_empty() {
        None
    } else {
        Some(sorted_strings(&ref_metrics))
    };
    let parse_errors = if parse_errors.is_empty() {
        None
    } else {
        Some(parse_errors)
    };
    output.rule_groups.push(RuleGroupMetrics {
        namespace: namespace.to_string(),
        group_name: group.name.clone(),
        metrics,
        parse_errors,
    });
    Ok(())
}

pub fn metrics_in_rule_groups(groups: &[RuleGroup]) -> BTreeSet<String> {
    let mut metrics = BTreeSet::new();
    for group in groups {
        for rule in &group.rules {
            metrics.extend(crate::analyze::prometheus::extract_metric_names(&rule.expr));
        }
    }
    metrics
}
