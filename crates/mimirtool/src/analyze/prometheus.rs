//! Ported from github.com/grafana/mimir/pkg/mimirtool/analyze/prometheus.go.

use std::collections::BTreeSet;

use mimir_promql::Parser;

pub fn extract_metric_names(query: &str) -> BTreeSet<String> {
    let parser = crate::util::create_promql_parser(false);
    let (expr, result) = parser.parse_expr(query);
    if result.is_err() {
        return BTreeSet::new();
    }
    let mut metrics = BTreeSet::new();
    if let Some(expr) = expr {
        mimir_promql::inspect(&expr, |node, _| {
            if let mimir_promql::Expr::VectorSelector(selector) = node {
                if !selector.name.is_empty() {
                    metrics.insert(selector.name.clone());
                }
            }
            Ok(())
        });
    }
    metrics
}
