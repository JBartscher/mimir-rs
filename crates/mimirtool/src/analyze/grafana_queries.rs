//! Ported from github.com/grafana/mimir/pkg/mimirtool/analyze/grafana.go.

use std::collections::BTreeSet;

use mimir_promql::{inspect, Expr, Parser};
use regex::Regex;
use serde_json::Value;

use crate::analyze::types::{sorted_strings, valid_metric_name};

pub fn replace_variables(query: &str) -> String {
    let mut query = query
        .replace("$__interval", "5m")
        .replace("$interval", "5m")
        .replace("$resolution", "5s")
        .replace("$__rate_interval", "15s")
        .replace("$rate_interval", "15s")
        .replace("$__range", "1d")
        .replace("${__range_s:glob}", "30")
        .replace("${__range_s}", "30")
        .replace("$latency_metrics", "0");
    if let Ok(re) = Regex::new(r"\[\$?(?-u:\w)+?]") {
        query = re.replace_all(&query, "[5m]").into_owned();
    }
    if let Ok(re) = Regex::new(r"\[\$?(?-u:\w)+:\$?(?-u:\w)+?]") {
        query = re.replace_all(&query, "[5m:1m]").into_owned();
    }
    query
}

pub fn parse_query(
    query: &str,
    metrics: &mut BTreeSet<String>,
    parser: &mimir_promql::PromQLParser,
) -> Result<(), String> {
    let replaced = replace_variables(query);
    let (expr, result) = parser.parse_expr(&replaced);
    result.map_err(|err| err.to_string())?;
    if let Some(expr) = expr {
        inspect(&expr, |node, _| {
            if let Expr::VectorSelector(selector) = node {
                if !selector.name.is_empty() {
                    metrics.insert(selector.name.clone());
                } else {
                    for matcher in &selector.label_matchers {
                        if matcher.name == mimir_promql::labels::METRIC_NAME
                            && valid_metric_name(&matcher.value)
                        {
                            metrics.insert(matcher.value.clone());
                            break;
                        }
                    }
                }
            }
            Ok(())
        });
    }
    Ok(())
}

pub fn metrics_from_templating(dashboard: &Value) -> BTreeSet<String> {
    let mut metrics = BTreeSet::new();
    if let Some(list) = dashboard
        .pointer("/templating/list")
        .and_then(Value::as_array)
    {
        for variable in list {
            for key in ["query", "definition"] {
                if let Some(query) = variable.get(key).and_then(Value::as_str) {
                    if let Some(metric) = query
                        .split(|c: char| !c.is_alphanumeric() && c != '_' && c != ':')
                        .find(|part| {
                            !part.is_empty()
                                && part
                                    .chars()
                                    .next()
                                    .is_some_and(|c| c.is_alphabetic() || c == '_')
                        })
                    {
                        metrics.insert(metric.to_string());
                    }
                }
            }
        }
    }
    metrics
}

pub fn metrics_from_dashboard(dashboard: &Value) -> BTreeSet<String> {
    let mut metrics = BTreeSet::new();
    collect_exprs(dashboard, &mut metrics);
    metrics
}

fn collect_exprs(value: &Value, metrics: &mut BTreeSet<String>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if key == "expr" || key == "query" {
                    if let Some(query) = value.as_str() {
                        metrics.extend(crate::analyze::prometheus::extract_metric_names(query));
                    }
                }
                collect_exprs(value, metrics);
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_exprs(value, metrics);
            }
        }
        _ => {}
    }
}

pub fn sorted_metrics(metrics: &BTreeSet<String>) -> Vec<String> {
    sorted_strings(metrics)
}
