//! Comparison-result formatting.

use crate::printer::Printer;
use crate::rules::compare::{NamespaceChange, NamespaceState};

pub fn print_comparison_result(
    printer: &Printer,
    results: &[NamespaceChange],
    verbose: bool,
) -> Result<(), String> {
    print!("{}", render_comparison_result(printer, results, verbose));
    Ok(())
}

/// printer.go PrintComparisonResult output.
pub fn render_comparison_result(
    printer: &Printer,
    results: &[NamespaceChange],
    verbose: bool,
) -> String {
    let mut out = String::new();
    let (created, updated, deleted) = crate::rules::compare::summarize_changes(results);
    if created + updated + deleted > 0 {
        out.push_str("Changes are indicated with the following symbols:\n");
        if created > 0 {
            out.push_str(&printer.sprintf("[green]  +[reset] created", &[]));
            out.push('\n');
        }
        if updated > 0 {
            out.push_str(&printer.sprintf("[yellow]  ~[reset] updated", &[]));
            out.push('\n');
        }
        if deleted > 0 {
            out.push_str(&printer.sprintf("[red]  -[reset] deleted", &[]));
            out.push('\n');
        }
        out.push('\n');
        out.push_str("The following changes will be made if the provided rule set is synced:\n");
    } else {
        out.push_str("no changes detected\n");
        return out;
    }
    for change in results {
        match change.state {
            NamespaceState::Created => {
                out.push_str(&printer.sprintf("[green]+ Namespace: %v\n", &[&change.namespace]));
                for group in &change.groups_created {
                    out.push_str(&printer.sprintf("[green]  + Group: %v\n", &[&group.name]));
                }
            }
            NamespaceState::Updated => {
                out.push_str(&printer.sprintf("[yellow]~ Namespace: %v\n", &[&change.namespace]));
                for group in &change.groups_created {
                    out.push_str(&printer.sprintf("[green]  + Group: %v\n", &[&group.name]));
                }
                for group in &change.groups_updated {
                    out.push_str(&printer.sprintf("[yellow]  ~ Group: %v\n", &[&group.new.name]));
                    if verbose {
                        let yaml = crate::rules::rwrulefmt::marshal_rule_group(&group.new)
                            .unwrap_or_default();
                        for line in yaml.split('\n') {
                            out.push_str(&printer.sprintf("[green]+ %v\n", &[line]));
                        }
                        let yaml = crate::rules::rwrulefmt::marshal_rule_group(&group.original)
                            .unwrap_or_default();
                        for line in yaml.split('\n') {
                            out.push_str(&printer.sprintf("[red]- %v\n", &[line]));
                        }
                    }
                }
                for group in &change.groups_deleted {
                    out.push_str(&printer.sprintf("[red]  - Group: %v\n", &[&group.name]));
                }
            }
            NamespaceState::Deleted => {
                out.push_str(&printer.sprintf("[red]- Namespace: %v\n", &[&change.namespace]));
                for group in &change.groups_deleted {
                    out.push_str(&printer.sprintf("[red]  - Group: %v\n", &[&group.name]));
                }
            }
            NamespaceState::Unchanged => {}
        }
    }
    out.push('\n');
    out.push_str(&format!(
        "Diff Summary: {created} Groups Created, {updated} Groups Updated, {deleted} Groups Deleted\n"
    ));
    out
}
