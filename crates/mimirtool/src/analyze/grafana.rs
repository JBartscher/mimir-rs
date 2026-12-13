//! Ported from github.com/grafana/mimir/pkg/mimirtool/analyze/grafana.go.

use std::collections::BTreeSet;

use regex::Regex;

use crate::analyze::grafana_queries::parse_query;

use crate::analyze::types::{DashboardMetrics, MetricsInGrafana};
use crate::minisdk::board::Board;
use crate::minisdk::panel::Panel;

fn metrics_from_panel(
    panel: &Panel,
    metrics: &mut BTreeSet<String>,
    parser: &mimir_promql::PromQLParser,
) -> Vec<String> {
    if !panel.supports_targets() {
        return vec![format!("unsupported panel type: {:?}", panel.panel_type)];
    }
    let mut errors = Vec::new();
    for target in panel.get_targets() {
        if target.expr.is_empty() {
            continue;
        }
        if let Err(err) = parse_query(&target.expr, metrics, parser) {
            errors.push(format!("query={}: {err}", target.expr));
        }
    }
    errors
}

fn get_query_from_templating(name: &str, query: &serde_json::Value) -> Result<String, String> {
    if let Some(query) = query.as_str() {
        return Ok(query.to_string());
    }
    if let Some(query) = query.get("query").and_then(|value| value.as_str()) {
        return Ok(query.to_string());
    }
    Err(format!("templating type error: name={name}"))
}

fn template_query(name: &str, raw: &serde_json::Value) -> Result<Option<String>, String> {
    let query = get_query_from_templating(name, raw)?;
    if let Ok(re) = Regex::new(r"(?s)label_values\((.+),.+\)") {
        if let Some(captures) = re.captures(&query) {
            return Ok(captures.get(1).map(|m| m.as_str().to_string()));
        }
    }
    if let Ok(re) = Regex::new(r"(?s)label_values\((.+)\)") {
        if re.is_match(&query) {
            return Ok(None);
        }
    }
    if let Ok(re) = Regex::new(r"(?s)query_result\((.+)\)") {
        if let Some(captures) = re.captures(&query) {
            return Ok(captures.get(1).map(|m| m.as_str().to_string()));
        }
    }
    Ok(Some(query))
}

pub fn metrics_from_templating(
    templating: &crate::minisdk::board::Templating,
    metrics: &mut BTreeSet<String>,
    parser: &mimir_promql::PromQLParser,
) -> Vec<String> {
    let mut errors = Vec::new();
    for variable in &templating.list {
        if variable.variable_type != "query" {
            continue;
        }
        let query = match template_query(&variable.name, &variable.query) {
            Ok(Some(query)) => query,
            Ok(None) => continue,
            Err(err) => {
                errors.push(err);
                continue;
            }
        };
        if let Err(err) = parse_query(&query, metrics, parser) {
            errors.push(format!("query={query}: {err}"));
        }
    }
    errors
}

pub fn parse_metrics_in_board(
    output: &mut MetricsInGrafana,
    board: &Board,
    parser: &mimir_promql::PromQLParser,
) {
    let mut parse_errors = Vec::new();
    let mut metrics = BTreeSet::new();
    for panel in &board.panels {
        parse_errors.extend(metrics_from_panel(panel, &mut metrics, parser));
        for sub_panel in &panel.panels {
            parse_errors.extend(metrics_from_panel(sub_panel, &mut metrics, parser));
        }
    }
    for row in &board.rows {
        for panel in &row.panels {
            parse_errors.extend(metrics_from_panel(panel, &mut metrics, parser));
        }
    }
    parse_errors.extend(metrics_from_templating(
        &board.templating,
        &mut metrics,
        parser,
    ));

    let mut metrics_in_board = Vec::new();
    for metric in metrics {
        if metric.is_empty() {
            continue;
        }
        metrics_in_board.push(metric.clone());
        output.overall_metrics.insert(metric);
    }
    output.dashboards.push(DashboardMetrics {
        slug: board.slug.clone(),
        uid: board.uid.clone(),
        title: board.title.clone(),
        metrics: metrics_in_board,
        parse_errors,
    });
}

pub use crate::analyze::grafana_queries::{
    metrics_from_dashboard, metrics_from_templating as metrics_from_dashboard_templating,
    replace_variables, sorted_metrics,
};
