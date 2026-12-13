//! Ported from github.com/grafana/mimir/pkg/mimirtool/analyze/rulefiles.go.

use std::collections::BTreeSet;

pub fn metrics_in_rule_file(path: &str) -> Result<BTreeSet<String>, String> {
    let namespaces = crate::rules::parser::parse(path)?;
    let mut metrics = BTreeSet::new();
    for namespace in namespaces {
        for group in namespace.groups {
            for rule in group.rules {
                metrics.extend(crate::analyze::prometheus::extract_metric_names(&rule.expr));
            }
        }
    }
    Ok(metrics)
}
