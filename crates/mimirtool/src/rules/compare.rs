//! Ported from github.com/grafana/mimir/pkg/mimirtool/rules/compare.go.

use crate::rules::rwrulefmt::{Rule, RuleGroup};

pub const ERR_NAME_DIFF: &str = "rule groups are named differently";
pub const ERR_INTERVAL_DIFF: &str = "rule groups have different intervals";
pub const ERR_DIFF_RULE_LEN: &str = "rule groups have a different number of rules";
pub const ERR_DIFF_RW_CONFIGS: &str = "rule groups have different remote write configs";
pub const ERR_DIFF_SOURCE_TENANTS: &str = "rule groups have different source tenants";
pub const ERR_DIFF_EVALUATION_DELAY: &str = "rule groups have different evaluation delay";
pub const ERR_DIFF_QUERY_OFFSET: &str = "rule groups have different query offset";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NamespaceState {
    #[default]
    Unchanged,
    Created,
    Updated,
    Deleted,
}

impl NamespaceState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unchanged => "unchanged",
            Self::Created => "created",
            Self::Updated => "updated",
            Self::Deleted => "deleted",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct UpdatedRuleGroup {
    pub new: RuleGroup,
    pub original: RuleGroup,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NamespaceChange {
    pub namespace: String,
    pub state: NamespaceState,
    pub groups_updated: Vec<UpdatedRuleGroup>,
    pub groups_created: Vec<RuleGroup>,
    pub groups_deleted: Vec<RuleGroup>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NamespaceChangeOperation {
    pub namespace: String,
    pub state: NamespaceState,
    pub rule_group: RuleGroup,
}

impl NamespaceChange {
    pub fn to_operations(&self) -> Vec<NamespaceChangeOperation> {
        let mut ops = Vec::new();
        for group in &self.groups_created {
            ops.push(NamespaceChangeOperation {
                namespace: self.namespace.clone(),
                state: NamespaceState::Created,
                rule_group: group.clone(),
            });
        }
        for group in &self.groups_updated {
            ops.push(NamespaceChangeOperation {
                namespace: self.namespace.clone(),
                state: NamespaceState::Updated,
                rule_group: group.new.clone(),
            });
        }
        for group in &self.groups_deleted {
            ops.push(NamespaceChangeOperation {
                namespace: self.namespace.clone(),
                state: NamespaceState::Deleted,
                rule_group: group.clone(),
            });
        }
        ops
    }
}

pub fn summarize_changes(changes: &[NamespaceChange]) -> (usize, usize, usize) {
    let mut created = 0;
    let mut updated = 0;
    let mut deleted = 0;
    for change in changes {
        created += change.groups_created.len();
        updated += change.groups_updated.len();
        deleted += change.groups_deleted.len();
    }
    (created, updated, deleted)
}

pub fn compare_groups(one: &RuleGroup, two: &RuleGroup) -> Result<(), String> {
    if one.name != two.name {
        return Err(ERR_NAME_DIFF.to_string());
    }
    if one.interval != two.interval {
        return Err(ERR_INTERVAL_DIFF.to_string());
    }
    if one.rules.len() != two.rules.len() {
        return Err(ERR_DIFF_RULE_LEN.to_string());
    }
    if one.remote_write.len() != two.remote_write.len() {
        return Err(ERR_DIFF_RW_CONFIGS.to_string());
    }
    if !duration_eq(one.evaluation_delay, two.evaluation_delay) {
        return Err(ERR_DIFF_EVALUATION_DELAY.to_string());
    }
    if !duration_eq(one.query_offset, two.query_offset) {
        return Err(ERR_DIFF_QUERY_OFFSET.to_string());
    }
    for (a, b) in one.remote_write.iter().zip(&two.remote_write) {
        if a.url != b.url {
            return Err(ERR_DIFF_RW_CONFIGS.to_string());
        }
    }
    if !string_slices_elements_match(&one.source_tenants, &two.source_tenants) {
        return Err(ERR_DIFF_SOURCE_TENANTS.to_string());
    }
    for (index, (a, b)) in one.rules.iter().zip(&two.rules).enumerate() {
        if !rules_equal(a, b) {
            return Err(format!("rule #{index} does not match {a} != {b}"));
        }
    }
    Ok(())
}

fn duration_eq(one: Option<i64>, two: Option<i64>) -> bool {
    one.unwrap_or(0) == two.unwrap_or(0)
}

pub fn string_slices_elements_match(one: &[String], two: &[String]) -> bool {
    use std::collections::BTreeSet;
    let one: BTreeSet<_> = one.iter().collect();
    let two: BTreeSet<_> = two.iter().collect();
    one == two
}

pub fn rules_equal(one: &Rule, two: &Rule) -> bool {
    if one.alert != two.alert
        || one.record != two.record
        || one.expr != two.expr
        || one.r#for != two.r#for
    {
        return false;
    }
    match (&one.annotations, &two.annotations) {
        (Some(a), Some(b)) if !string_maps_equal(a, b) => return false,
        (Some(_), None) | (None, Some(_)) => return false,
        _ => {}
    }
    match (&one.labels, &two.labels) {
        (Some(a), Some(b)) if !string_maps_equal(a, b) => return false,
        (Some(_), None) | (None, Some(_)) => return false,
        _ => {}
    }
    true
}

fn string_maps_equal(
    one: &indexmap::IndexMap<String, String>,
    two: &indexmap::IndexMap<String, String>,
) -> bool {
    one.len() == two.len()
        && one
            .iter()
            .all(|(key, value)| two.get(key).is_some_and(|other| other == value))
}

pub fn compare_namespaces(
    original: &crate::rules::parser::RuleNamespace,
    new: &crate::rules::parser::RuleNamespace,
) -> NamespaceChange {
    let mut result = NamespaceChange {
        namespace: new.namespace.clone(),
        ..Default::default()
    };
    let mut original_groups: std::collections::BTreeMap<String, RuleGroup> = original
        .groups
        .iter()
        .map(|group| (group.name.clone(), group.clone()))
        .collect();
    for new_group in &new.groups {
        match original_groups.remove(&new_group.name) {
            None => {
                result.state = NamespaceState::Updated;
                result.groups_created.push(new_group.clone());
            }
            Some(original_group) => {
                if compare_groups(new_group, &original_group).is_err() {
                    result.state = NamespaceState::Updated;
                    result.groups_updated.push(UpdatedRuleGroup {
                        new: new_group.clone(),
                        original: original_group,
                    });
                }
            }
        }
    }
    for (_, group) in original_groups {
        result.state = NamespaceState::Updated;
        result.groups_deleted.push(group);
    }
    result
}
pub trait RuleChangeClient: Sync {
    fn create_rule_group(&self, namespace: &str, group: &RuleGroup) -> Result<(), String>;
    fn delete_rule_group(&self, namespace: &str, group: &str) -> Result<(), String>;
}

pub fn execute_namespace_changes(
    client: &dyn RuleChangeClient,
    changes: &[NamespaceChange],
    concurrency_limit: usize,
) -> Result<(), String> {
    execute_namespace_changes_with_logger(
        client,
        changes,
        concurrency_limit,
        &crate::log::Logger::new("info").unwrap_or_default(),
    )
}

/// commands/rules.go executeChanges: dskit concurrency.ForEachJob over the operations, stopping
/// on the first error.
pub fn execute_namespace_changes_with_logger(
    client: &dyn RuleChangeClient,
    changes: &[NamespaceChange],
    concurrency_limit: usize,
    logger: &crate::log::Logger,
) -> Result<(), String> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let ops: Vec<NamespaceChangeOperation> = changes
        .iter()
        .flat_map(|change| change.to_operations())
        .collect();
    if ops.is_empty() {
        return Ok(());
    }
    let concurrency = if concurrency_limit == 0 {
        ops.len()
    } else {
        concurrency_limit.min(ops.len())
    };
    let next = AtomicUsize::new(0);
    let cancelled = AtomicBool::new(false);
    let first_error = std::sync::Mutex::new(None::<String>);
    let run = |op: &NamespaceChangeOperation| -> Result<(), String> {
        logger.info(
            "syncing group",
            &[
                ("state", op.state.as_str().to_string()),
                ("group", op.rule_group.name.clone()),
                ("namespace", op.namespace.clone()),
            ],
        );
        match op.state {
            NamespaceState::Created | NamespaceState::Updated => {
                client.create_rule_group(&op.namespace, &op.rule_group)
            }
            NamespaceState::Deleted => client.delete_rule_group(&op.namespace, &op.rule_group.name),
            NamespaceState::Unchanged => Err(format!(
                "internal error: unexpected operation {:?}",
                op.state.as_str()
            )),
        }
    };
    std::thread::scope(|scope| {
        for _ in 0..concurrency {
            scope.spawn(|| {
                while !cancelled.load(Ordering::SeqCst) {
                    let index = next.fetch_add(1, Ordering::SeqCst);
                    let Some(op) = ops.get(index) else {
                        return;
                    };
                    if let Err(err) = run(op) {
                        cancelled.store(true, Ordering::SeqCst);
                        let mut first = first_error.lock().unwrap_or_else(|e| e.into_inner());
                        if first.is_none() {
                            *first = Some(err);
                        }
                        return;
                    }
                }
            });
        }
    });
    match first_error.into_inner().unwrap_or_else(|e| e.into_inner()) {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

impl std::fmt::Display for crate::rules::rwrulefmt::Rule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{{} {} {} {} {} map[{}] map[{}] {}}}",
            self.record,
            self.alert,
            self.expr,
            format_duration(self.r#for),
            format_duration(self.keep_firing_for),
            labels_debug(&self.labels),
            labels_debug(&self.annotations),
            match &self.metadata {
                Some(_) => "<nil>",
                None => "<nil>",
            }
        )
    }
}

fn format_duration(ms: i64) -> String {
    crate::rules::rwrulefmt::format_duration(ms)
}

fn labels_debug(labels: &Option<indexmap::IndexMap<String, String>>) -> String {
    labels
        .as_ref()
        .map(|labels| {
            let mut entries: Vec<_> = labels.iter().collect();
            entries.sort();
            entries
                .into_iter()
                .map(|(key, value)| format!("{key}:{value}"))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default()
}
