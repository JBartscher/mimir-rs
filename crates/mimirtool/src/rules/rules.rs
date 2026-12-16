//! Ported from github.com/grafana/mimir/pkg/mimirtool/rules/rules.go.

use mimir_promql::Parser;

use crate::rules::rwrulefmt::Rule;

pub fn get_rule_name(rule: &Rule) -> &str {
    if !rule.record.is_empty() {
        &rule.record
    } else {
        &rule.alert
    }
}

fn parse_expr(
    parser: &mimir_promql::PromQLParser,
    input: &str,
) -> Result<mimir_promql::Expr, String> {
    match parser.parse_expr(input) {
        (Some(expr), Ok(())) => Ok(expr),
        (_, Err(err)) => Err(format!("{err}")),
        (None, Ok(())) => Err("empty expression".to_string()),
    }
}

pub fn lint_expressions(
    namespace: &mut crate::rules::parser::RuleNamespace,
) -> Result<(usize, usize), String> {
    lint_expressions_with(
        namespace,
        &crate::util::create_promql_parser(false),
        &crate::log::Logger::default(),
    )
}

/// RuleNamespace.LintExpressions.
pub fn lint_expressions_with(
    namespace: &mut crate::rules::parser::RuleNamespace,
    parser: &mimir_promql::PromQLParser,
    logger: &crate::log::Logger,
) -> Result<(usize, usize), String> {
    let mut count = 0;
    let mut modified = 0;
    for group in &mut namespace.groups {
        for rule in &mut group.rules {
            logger.debug(
                "linting expression",
                &[
                    ("language", "PromQL".to_string()),
                    ("rule", get_rule_name(rule).to_string()),
                ],
            );
            let parsed = parse_expr(parser, &rule.expr)?.to_string();
            count += 1;
            if rule.expr != parsed {
                logger.debug(
                    "expression differs",
                    &[
                        ("rule", get_rule_name(rule).to_string()),
                        ("currentExpr", rule.expr.clone()),
                        ("afterExpr", parsed.clone()),
                    ],
                );
                rule.expr = parsed;
                modified += 1;
            }
        }
    }
    Ok((count, modified))
}

const BAD_RECORDING_RULE_NAME: &str =
    "recording rule name does not match level:metric:operation format, must contain at least one colon";

pub fn check_recording_rules(
    namespace: &crate::rules::parser::RuleNamespace,
    strict: bool,
) -> usize {
    let mut count = 0;
    for (group, rule) in bad_recording_rules(namespace, strict) {
        count += 1;
        crate::backfill::verify::run::log_line(
            "error",
            "bad recording rule name",
            &bad_recording_rule_fields(namespace, group, rule),
        );
    }
    count
}

/// RuleNamespace.CheckRecordingRules.
pub fn check_recording_rules_with_logger(
    namespace: &crate::rules::parser::RuleNamespace,
    strict: bool,
    logger: &crate::log::Logger,
) -> usize {
    let required_chunks = if strict { 3 } else { 2 };
    let mut count = 0;
    for group in &namespace.groups {
        for rule in &group.rules {
            if rule.record.is_empty() {
                continue;
            }
            logger.debug(
                "linting recording rule name",
                &[("rule", rule.record.clone())],
            );
            if rule.record.split(':').count() < required_chunks {
                count += 1;
                logger.error(
                    "bad recording rule name",
                    &bad_recording_rule_fields(namespace, group, rule),
                );
            }
        }
    }
    count
}

fn bad_recording_rules(
    namespace: &crate::rules::parser::RuleNamespace,
    strict: bool,
) -> Vec<(&crate::rules::rwrulefmt::RuleGroup, &Rule)> {
    let required_chunks = if strict { 3 } else { 2 };
    namespace
        .groups
        .iter()
        .flat_map(|group| group.rules.iter().map(move |rule| (group, rule)))
        .filter(|(_, rule)| {
            !rule.record.is_empty() && rule.record.split(':').count() < required_chunks
        })
        .collect()
}

fn bad_recording_rule_fields(
    namespace: &crate::rules::parser::RuleNamespace,
    group: &crate::rules::rwrulefmt::RuleGroup,
    rule: &Rule,
) -> Vec<(&'static str, String)> {
    vec![
        ("rule", get_rule_name(rule).to_string()),
        ("ruleGroup", group.name.clone()),
        ("file", namespace.filepath.clone()),
        ("error", BAD_RECORDING_RULE_NAME.to_string()),
    ]
}

pub fn aggregate_by(
    namespace: &mut crate::rules::parser::RuleNamespace,
    label: &str,
) -> Result<(usize, usize), String> {
    aggregate_by_with(
        namespace,
        label,
        None,
        &crate::util::create_promql_parser(false),
        &crate::log::Logger::default(),
    )
}

pub type ApplyTo<'a> = &'a dyn Fn(&crate::rules::rwrulefmt::RuleGroup, &Rule) -> bool;

/// RuleNamespace.AggregateBy: rules for which apply_to returns false are counted but untouched.
pub fn aggregate_by_with(
    namespace: &mut crate::rules::parser::RuleNamespace,
    label: &str,
    apply_to: Option<ApplyTo<'_>>,
    parser: &mimir_promql::PromQLParser,
    logger: &crate::log::Logger,
) -> Result<(usize, usize), String> {
    let mut count = 0;
    let mut modified = 0;
    for group_index in 0..namespace.groups.len() {
        for rule_index in 0..namespace.groups[group_index].rules.len() {
            let group = &namespace.groups[group_index];
            let rule = &group.rules[rule_index];
            if apply_to.is_some_and(|apply_to| !apply_to(group, rule)) {
                logger.debug(
                    "skipped",
                    &[
                        ("group", group.name.clone()),
                        ("rule", get_rule_name(rule).to_string()),
                    ],
                );
                count += 1;
                continue;
            }
            logger.debug(
                "evaluating...",
                &[("rule", get_rule_name(rule).to_string())],
            );
            let mut expr = parse_expr(parser, &rule.expr)?;
            count += 1;
            add_aggregation_label(&mut expr, label);
            let updated = expr.to_string();
            if rule.expr != updated {
                logger.debug(
                    "expression differs",
                    &[
                        ("rule", get_rule_name(rule).to_string()),
                        ("currentExpr", rule.expr.clone()),
                        ("afterExpr", updated.clone()),
                    ],
                );
                namespace.groups[group_index].rules[rule_index].expr = updated;
                modified += 1;
            }
        }
    }
    Ok((count, modified))
}

fn add_aggregation_label(expr: &mut mimir_promql::Expr, label: &str) {
    use mimir_promql::Expr;
    match expr {
        Expr::Aggregate(aggregate) => {
            if !aggregate.without && !aggregate.grouping.iter().any(|item| item == label) {
                aggregate.grouping.push(label.to_string());
            }
            if let Some(child) = &mut aggregate.expr {
                add_aggregation_label(child, label);
            }
            if let Some(param) = &mut aggregate.param {
                add_aggregation_label(param, label);
            }
        }
        Expr::Binary(binary) => {
            if let Some(matching) = &mut binary.vector_matching {
                if matching.on
                    && !matching.matching_labels.iter().any(|item| item == label)
                    && !matching.include.iter().any(|item| item == label)
                {
                    matching.matching_labels.push(label.to_string());
                }
            }
            add_aggregation_label(&mut binary.lhs, label);
            add_aggregation_label(&mut binary.rhs, label);
        }
        Expr::Call(call) => {
            for arg in &mut call.args.0 {
                add_aggregation_label(arg, label);
            }
        }
        Expr::MatrixSelector(matrix) => add_aggregation_label(&mut matrix.vector_selector, label),
        Expr::Subquery(subquery) => add_aggregation_label(&mut subquery.expr, label),
        Expr::Paren(paren) => add_aggregation_label(&mut paren.expr, label),
        Expr::Unary(unary) => add_aggregation_label(&mut unary.expr, label),
        Expr::StepInvariant(step) => add_aggregation_label(&mut step.expr, label),
        Expr::Duration(duration) => {
            if let Some(lhs) = &mut duration.lhs {
                add_aggregation_label(lhs, label);
            }
            if let Some(rhs) = &mut duration.rhs {
                add_aggregation_label(rhs, label);
            }
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => {}
    }
}

pub fn validate_rule_group(group: &crate::rules::rwrulefmt::RuleGroup) -> Vec<String> {
    crate::rules::rulefmt::validate_rule_group(
        group,
        &crate::rules::rulefmt::RuleGroupNode::default(),
        &crate::util::create_promql_parser(false),
    )
}
