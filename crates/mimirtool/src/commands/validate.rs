//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/validate.go.

use anyhow::Result;
use mimir_promql::labels::{LabelMatcher, METRIC_NAME};
use mimir_promql::{inspect, Expr, Parser, VectorSelector};

use crate::env_var::EnvVarNames;
use crate::rules::rwrulefmt::Rule;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AlertCheckResult {
    pub failure: bool,
    pub alert_name: String,
    pub message: String,
}

const CLASSIC_HISTOGRAM_SUFFIXES: [&str; 3] = ["_bucket", "_count", "_sum"];

pub fn alerts_check_native_version_exists(rules: &[Rule]) -> Vec<AlertCheckResult> {
    let parser = crate::util::create_promql_parser(false);
    let mut results = Vec::new();
    let mut i = 0;
    while i < rules.len() {
        let classic_selectors = match find_classic_histogram_selectors(&parser, &rules[i].expr) {
            Ok(selectors) => selectors,
            Err(err) => {
                results.push(AlertCheckResult {
                    failure: true,
                    alert_name: rules[i].alert.clone(),
                    message: format!("failed to parse rule expression: {err}"),
                });
                i += 1;
                continue;
            }
        };

        if classic_selectors.is_empty() {
            results.push(AlertCheckResult {
                alert_name: rules[i].alert.clone(),
                message: "skipped (no classic histogram selectors)".to_string(),
                ..Default::default()
            });
            i += 1;
            continue;
        }

        if i == rules.len() - 1 {
            results.push(AlertCheckResult {
                failure: true,
                alert_name: rules[i].alert.clone(),
                message: format!(
                    "rule with metric {:?} should have a native version, but is the last rule",
                    format_selector_list(&classic_selectors)
                ),
            });
            i += 1;
            continue;
        }
        if rules[i].alert != rules[i + 1].alert {
            results.push(AlertCheckResult {
                failure: true,
                alert_name: rules[i].alert.clone(),
                message: format!(
                    "rule with metric {:?} should have a native version, but got {:?}",
                    format_selector_list(&classic_selectors),
                    rules[i + 1].alert
                ),
            });
            i += 1;
            continue;
        }

        let next_rule = match parse_expr(&parser, &rules[i + 1].expr) {
            Ok(expr) => expr,
            Err(err) => {
                results.push(AlertCheckResult {
                    failure: true,
                    alert_name: rules[i + 1].alert.clone(),
                    message: format!("failed to parse rule expression: {err}"),
                });
                i += 1;
                continue;
            }
        };
        let mut found = vec![false; classic_selectors.len()];
        inspect(&next_rule, |node, _| {
            if let Expr::VectorSelector(vs) = node {
                for (index, classic) in classic_selectors.iter().enumerate() {
                    for suffix in CLASSIC_HISTOGRAM_SUFFIXES {
                        if vs.name == trim_suffix(&classic.name, suffix) {
                            if non_name_label_matchers_equal(
                                &vs.label_matchers,
                                &classic.label_matchers,
                            ) {
                                found[index] = true;
                            }
                            break;
                        }
                    }
                }
            }
            Ok(())
        });
        if found.iter().filter(|found| **found).count() < classic_selectors.len() {
            results.push(AlertCheckResult {
                failure: true,
                alert_name: rules[i].alert.clone(),
                message: format!(
                    "found {} matching rules in vector selector",
                    found.iter().filter(|found| **found).count()
                ),
            });
            i += 1;
            continue;
        }

        results.push(AlertCheckResult {
            alert_name: rules[i].alert.clone(),
            message: "valid".to_string(),
            ..Default::default()
        });
        results.push(AlertCheckResult {
            alert_name: rules[i + 1].alert.clone(),
            message: "valid".to_string(),
            ..Default::default()
        });
        i += 2;
    }
    results
}

#[allow(non_snake_case)]
pub fn alertsCheckNativeVersionExists(rules: &[Rule]) -> Vec<AlertCheckResult> {
    alerts_check_native_version_exists(rules)
}

fn parse_expr(parser: &mimir_promql::PromQLParser, expr: &str) -> Result<Expr, String> {
    let (parsed, result) = parser.parse_expr(expr);
    result.map_err(|err| err.to_string())?;
    parsed.ok_or_else(|| "empty expression".to_string())
}

fn find_classic_histogram_selectors(
    parser: &mimir_promql::PromQLParser,
    expr: &str,
) -> Result<Vec<VectorSelector>, String> {
    let parsed = parse_expr(parser, expr)?;
    let mut selectors = Vec::new();
    inspect(&parsed, |node, _| {
        if let Expr::VectorSelector(vs) = node {
            if CLASSIC_HISTOGRAM_SUFFIXES
                .iter()
                .any(|suffix| vs.name.ends_with(suffix))
            {
                selectors.push((**vs).clone());
            }
        }
        Ok(())
    });
    Ok(selectors)
}

fn trim_suffix(value: &str, suffix: &str) -> String {
    value.strip_suffix(suffix).unwrap_or(value).to_string()
}

fn non_name_label_matchers_equal(a: &[LabelMatcher], b: &[LabelMatcher]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut a = a.to_vec();
    let mut b = b.to_vec();
    a.sort_by(|left, right| left.name.cmp(&right.name));
    b.sort_by(|left, right| left.name.cmp(&right.name));
    for (left, right) in a.iter().zip(&b) {
        if left.name == METRIC_NAME || right.name == METRIC_NAME {
            continue;
        }
        if left.name != right.name
            || left.value != right.value
            || left.match_type != right.match_type
        {
            return false;
        }
    }
    true
}

fn format_selector_list(selectors: &[VectorSelector]) -> String {
    selectors
        .iter()
        .map(|selector| selector.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn run(ctx: &crate::kingpin::Context, _env: &EnvVarNames) -> Result<()> {
    match ctx.command.as_slice() {
        [_, command] if command == "alerts-file" => {
            let files = ctx.args("files");
            let parser = crate::util::create_promql_parser(false);
            let namespaces = crate::rules::parser::parse_files_with_parser("mimir", files, &parser)
                .map_err(|err| anyhow::anyhow!("failed to parse rule files: {err}"))?;
            type Check = fn(&[Rule]) -> Vec<AlertCheckResult>;
            let checks: &[(&str, Check)] =
                &[("native-versions-exists", alerts_check_native_version_exists)];
            let mut failures = 0usize;
            for namespace in namespaces.values() {
                for group in &namespace.groups {
                    let mut results = Vec::new();
                    for (name, check) in checks {
                        let result = check(&group.rules);
                        if !result.is_empty() {
                            results.push((*name, result));
                        }
                    }
                    for (check_name, result) in results {
                        for item in result {
                            if !ctx.bool("verbose") && !item.failure {
                                continue;
                            }
                            let icon = if item.failure { "❌" } else { "✅" };
                            if item.failure {
                                failures += 1;
                            }
                            println!(
                                "{icon}{check_name}/{}: {:?}: {}",
                                group.name, item.alert_name, item.message
                            );
                        }
                    }
                }
            }
            if failures > 0 && ctx.bool("set-exit-code") {
                return Err(anyhow::anyhow!("detected {failures} failures"));
            }
            if failures > 0 {
                println!(
                    "
Detected {failures} failures"
                );
            }
            Ok(())
        }
        [_, command, ..] => Err(anyhow::anyhow!("unknown validate command: {command}")),
        _ => Err(anyhow::anyhow!("validate requires a subcommand")),
    }
}
