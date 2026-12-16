//! Ported from github.com/prometheus/prometheus/model/rulefmt/rulefmt.go (Error, WrappedError,
//! RuleNode, Rule.Validate, testTemplateParsing), github.com/prometheus/common/model/time.go
//! (ParseDuration, Duration.String, Duration.UnmarshalYAML) and
//! github.com/grafana/mimir/pkg/mimirtool/rules/rules.go (RuleNamespace.Validate,
//! ValidateRuleGroup) with model.LegacyValidation.

use mimir_config::yaml_v3::{parse_first_document, Document, Kind};
use mimir_promql::ast::go_quote;

use crate::rules::parser::RuleNamespace;
use crate::rules::rwrulefmt::{Rule, RuleGroup};

/// yaml.v3 node position; (0, 0) is the zero node Go uses for absent fields.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Pos {
    pub line: usize,
    pub column: usize,
}

/// rulefmt.RuleNode positions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleNode {
    pub record: Pos,
    pub alert: Pos,
    pub expr: Pos,
    pub metadata: Pos,
    pub metadata_type: Pos,
    pub metadata_help: Pos,
    pub metadata_unit: Pos,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleGroupNode {
    pub rules: Vec<RuleNode>,
}

struct WrappedError {
    err: String,
    node: Option<Pos>,
    node_alt: Option<Pos>,
}

/// rulefmt.Error.Error().
fn format_error(group: &str, rule: usize, rule_name: &str, err: &WrappedError) -> String {
    match (err.node, err.node_alt) {
        (Some(node), Some(alt)) => format!(
            "{}:{}: {}:{}: group {}, rule {}, {}: {}",
            node.line,
            node.column,
            alt.line,
            alt.column,
            go_quote(group),
            rule,
            go_quote(rule_name),
            err.err
        ),
        (Some(node), None) => format!(
            "{}:{}: group {}, rule {}, {}: {}",
            node.line,
            node.column,
            go_quote(group),
            rule,
            go_quote(rule_name),
            err.err
        ),
        _ => format!(
            "group {}, rule {}, {}: {}",
            go_quote(group),
            rule,
            go_quote(rule_name),
            err.err
        ),
    }
}

/// model.LegacyValidation IsValidMetricName.
pub fn is_valid_legacy_metric_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' || c == ':' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
}

/// model.LegacyValidation IsValidLabelName.
pub fn is_valid_legacy_label_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_valid_metric_type(metric_type: &str) -> bool {
    matches!(
        metric_type,
        "counter"
            | "gauge"
            | "histogram"
            | "gaugehistogram"
            | "summary"
            | "info"
            | "stateset"
            | "unknown"
    )
}

fn error_node(primary: Pos, fallback: Pos) -> Pos {
    if primary.line != 0 {
        primary
    } else {
        fallback
    }
}

/// rulefmt.Rule.Validate with model.LegacyValidation.
fn validate_rule(
    rule: &Rule,
    node: &RuleNode,
    parser: &mimir_promql::PromQLParser,
) -> Vec<WrappedError> {
    let mut nodes = Vec::new();
    let mut push = |err: String, node: Option<Pos>, node_alt: Option<Pos>| {
        nodes.push(WrappedError {
            err,
            node,
            node_alt,
        })
    };
    if !rule.record.is_empty() && !rule.alert.is_empty() {
        push(
            "only one of 'record' and 'alert' must be set".to_string(),
            Some(node.record),
            Some(node.alert),
        );
    }
    if rule.record.is_empty() && rule.alert.is_empty() {
        push(
            "one of 'record' or 'alert' must be set".to_string(),
            Some(node.record),
            Some(node.alert),
        );
    }
    if rule.expr.is_empty() {
        push(
            "field 'expr' must be set in rule".to_string(),
            Some(node.expr),
            None,
        );
    } else {
        use mimir_promql::Parser;
        let (_, result) = parser.parse_expr(&rule.expr);
        if let Err(err) = result {
            push(
                format!("could not parse expression: {err}"),
                Some(node.expr),
                None,
            );
        }
    }
    if !rule.record.is_empty() {
        if rule.annotations.as_ref().is_some_and(|a| !a.is_empty()) {
            push(
                "invalid field 'annotations' in recording rule".to_string(),
                Some(node.record),
                None,
            );
        }
        if rule.r#for != 0 {
            push(
                "invalid field 'for' in recording rule".to_string(),
                Some(node.record),
                None,
            );
        }
        if rule.keep_firing_for != 0 {
            push(
                "invalid field 'keep_firing_for' in recording rule".to_string(),
                Some(node.record),
                None,
            );
        }
        if !is_valid_legacy_metric_name(&rule.record) {
            push(
                format!("invalid recording rule name: {}", rule.record),
                Some(node.record),
                None,
            );
        }
        if rule.record.contains('{') || rule.record.contains('}') {
            push(
                format!(
                    "braces present in the recording rule name; should it be in expr?: {}",
                    rule.record
                ),
                Some(node.record),
                None,
            );
        }
        if let Some(metadata) = &rule.metadata {
            if !metadata.metric_type.is_empty() && !is_valid_metric_type(&metadata.metric_type) {
                push(
                    format!(
                        "invalid metric type {} in recording rule",
                        go_quote(&metadata.metric_type)
                    ),
                    Some(error_node(node.metadata_type, node.record)),
                    None,
                );
            }
        }
    }
    if !rule.alert.is_empty() && rule.metadata.is_some() {
        push(
            "invalid field 'metadata' in alerting rule".to_string(),
            Some(error_node(node.metadata, node.alert)),
            None,
        );
    }
    for name in rule.labels.iter().flatten().map(|(name, _)| name) {
        if !is_valid_legacy_label_name(name) || name == "__name__" {
            push(format!("invalid label name: {name}"), None, None);
        }
    }
    for name in rule.annotations.iter().flatten().map(|(name, _)| name) {
        if !is_valid_legacy_label_name(name) {
            push(format!("invalid annotation name: {name}"), None, None);
        }
    }
    for err in test_template_parsing(rule) {
        push(err, None, None);
    }
    nodes
}

/// rulefmt.testTemplateParsing.
fn test_template_parsing(rule: &Rule) -> Vec<String> {
    let mut errs = Vec::new();
    if rule.alert.is_empty() {
        return errs;
    }
    const DEFS: &str = "{{$labels := .Labels}}{{$externalLabels := .ExternalLabels}}{{$externalURL := .ExternalURL}}{{$value := .Value}}";
    let name = format!("__alert_{}", rule.alert);
    let parse_test = |text: &str| {
        crate::rules::gotemplate::parse_check(
            &name,
            &format!("{DEFS}{text}"),
            crate::rules::gotemplate::PROMETHEUS_TEMPLATE_FUNCS,
        )
    };
    for (key, value) in rule.labels.iter().flatten() {
        if let Err(err) = parse_test(value) {
            errs.push(format!("label {}: {err}", go_quote(key)));
        }
    }
    for (key, value) in rule.annotations.iter().flatten() {
        if let Err(err) = parse_test(value) {
            errs.push(format!("annotation {}: {err}", go_quote(key)));
        }
    }
    errs
}

/// mimirtool rules.ValidateRuleGroup.
pub fn validate_rule_group(
    group: &RuleGroup,
    node: &RuleGroupNode,
    parser: &mimir_promql::PromQLParser,
) -> Vec<String> {
    let mut errs = Vec::new();
    let empty = RuleNode::default();
    for (index, rule) in group.rules.iter().enumerate() {
        let rule_node = node.rules.get(index).unwrap_or(&empty);
        let rule_name = if !rule.alert.is_empty() {
            &rule.alert
        } else {
            &rule.record
        };
        for err in validate_rule(rule, rule_node, parser) {
            errs.push(format_error(&group.name, index, rule_name, &err));
        }
    }
    errs
}

/// mimirtool RuleNamespace.Validate.
pub fn validate_namespace(
    namespace: &RuleNamespace,
    group_nodes: &[RuleGroupNode],
    parser: &mimir_promql::PromQLParser,
) -> Vec<String> {
    let mut errs = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let empty = RuleGroupNode::default();
    for (index, group) in namespace.groups.iter().enumerate() {
        if group.name.is_empty() {
            errs.push("group name should not be empty".to_string());
        }
        if !seen.insert(group.name.as_str()) {
            errs.push(format!(
                "group name: {} is repeated in the same namespace",
                go_quote(&group.name)
            ));
        }
        errs.extend(validate_rule_group(
            group,
            group_nodes.get(index).unwrap_or(&empty),
            parser,
        ));
    }
    errs
}

/// A yaml.v3 document of a multi-document stream with its absolute line offset.
pub struct YamlDocument {
    doc: Document,
    line_offset: usize,
}

/// Splits a stream into documents like successive yaml.v3 Decoder.Decode calls.
pub fn parse_documents(content: &[u8]) -> Result<Vec<YamlDocument>, String> {
    let mut docs = Vec::new();
    let mut offset = 0usize;
    let mut line_offset = 0usize;
    while offset < content.len() {
        let rest = &content[offset..];
        let Some(doc) = parse_first_document(rest)? else {
            break;
        };
        let end = doc.end_offset.min(rest.len());
        let consumed = &rest[..end];
        docs.push(YamlDocument { doc, line_offset });
        if end == 0 {
            break;
        }
        line_offset += consumed.iter().filter(|b| **b == b'\n').count();
        offset += end;
    }
    Ok(docs)
}

impl YamlDocument {
    fn resolve(&self, mut index: usize) -> usize {
        let mut hops = 0;
        while let Some(target) = self.doc.nodes[index].alias {
            index = target;
            hops += 1;
            if hops > 64 {
                break;
            }
        }
        index
    }

    fn root_value(&self) -> Option<usize> {
        let root = &self.doc.nodes[self.doc.root];
        let value = if root.kind == Kind::Document {
            *root.content.first()?
        } else {
            self.doc.root
        };
        Some(self.resolve(value))
    }

    fn pos(&self, index: usize) -> Pos {
        let node = &self.doc.nodes[index];
        Pos {
            line: node.line + self.line_offset,
            column: node.column,
        }
    }

    fn mapping_entries(&self, index: usize) -> Vec<(String, usize)> {
        let node = &self.doc.nodes[self.resolve(index)];
        if node.kind != Kind::Mapping {
            return Vec::new();
        }
        node.content
            .chunks(2)
            .filter(|pair| pair.len() == 2)
            .map(|pair| (self.doc.nodes[self.resolve(pair[0])].value.clone(), pair[1]))
            .collect()
    }

    fn mapping_get(&self, index: usize, key: &str) -> Option<usize> {
        self.mapping_entries(index)
            .into_iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }

    fn sequence_items(&self, index: usize) -> Vec<usize> {
        let node = &self.doc.nodes[self.resolve(index)];
        if node.kind != Kind::Sequence {
            return Vec::new();
        }
        node.content.clone()
    }

    /// Positions decoded into mimirtool's ruleNamespaceNode.
    pub fn group_nodes(&self) -> Vec<RuleGroupNode> {
        let Some(root) = self.root_value() else {
            return Vec::new();
        };
        let Some(groups) = self.mapping_get(root, "groups") else {
            return Vec::new();
        };
        self.sequence_items(groups)
            .into_iter()
            .map(|group| RuleGroupNode {
                rules: self
                    .mapping_get(group, "rules")
                    .map(|rules| self.sequence_items(rules))
                    .unwrap_or_default()
                    .into_iter()
                    .map(|rule| self.rule_node(rule))
                    .collect(),
            })
            .collect()
    }

    fn rule_node(&self, rule: usize) -> RuleNode {
        let field = |key: &str| {
            self.mapping_get(rule, key)
                .map(|index| self.pos(index))
                .unwrap_or_default()
        };
        let mut node = RuleNode {
            record: field("record"),
            alert: field("alert"),
            expr: field("expr"),
            metadata: field("metadata"),
            ..Default::default()
        };
        if let Some(metadata) = self.mapping_get(rule, "metadata") {
            let meta = |key: &str| {
                self.mapping_get(metadata, key)
                    .map(|index| self.pos(index))
                    .unwrap_or_default()
            };
            node.metadata_type = meta("type");
            node.metadata_help = meta("help");
            node.metadata_unit = meta("unit");
        }
        node
    }

    /// First model.Duration.UnmarshalYAML failure in decode order (yaml.v3 aborts the
    /// decode on it, ahead of any collected type errors).
    pub fn first_duration_error(&self) -> Option<String> {
        let root = self.root_value()?;
        for (key, groups) in self.mapping_entries(root) {
            if key != "groups" {
                continue;
            }
            for group in self.sequence_items(groups) {
                for (key, value) in self.mapping_entries(group) {
                    match key.as_str() {
                        "interval" | "evaluation_delay" | "query_offset" => {
                            if let Some(err) = self.duration_error(value) {
                                return Some(err);
                            }
                        }
                        "rules" => {
                            for rule in self.sequence_items(value) {
                                for (key, value) in self.mapping_entries(rule) {
                                    if key == "for" || key == "keep_firing_for" {
                                        if let Some(err) = self.duration_error(value) {
                                            return Some(err);
                                        }
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        None
    }

    fn duration_error(&self, index: usize) -> Option<String> {
        let node = &self.doc.nodes[self.resolve(index)];
        if node.kind != Kind::Scalar || node.tag == "!!null" {
            return None;
        }
        parse_duration(&node.value).err()
    }
}

/// model.ParseDuration; returns milliseconds.
pub fn parse_duration(input: &str) -> Result<i64, String> {
    match input {
        "0" => return Ok(0),
        "" => return Err("empty duration string".to_string()),
        _ => {}
    }
    let invalid = || format!("not a valid duration string: {}", go_quote(input));
    let unit_of = |unit: &str| -> Option<(u32, u64)> {
        Some(match unit {
            "ms" => (7, 1_000_000),
            "s" => (6, 1_000_000_000),
            "m" => (5, 60 * 1_000_000_000),
            "h" => (4, 3600 * 1_000_000_000),
            "d" => (3, 24 * 3600 * 1_000_000_000),
            "w" => (2, 7 * 24 * 3600 * 1_000_000_000),
            "y" => (1, 365 * 24 * 3600 * 1_000_000_000),
            _ => return None,
        })
    };
    let bytes = input.as_bytes();
    let mut i = 0;
    let mut dur: u64 = 0;
    let mut last_unit_pos = 0;
    while i < bytes.len() {
        if !bytes[i].is_ascii_digit() {
            return Err(invalid());
        }
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        let value: u64 = input[start..i].parse().map_err(|_| invalid())?;
        let unit_start = i;
        while i < bytes.len() && !bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == unit_start {
            return Err(invalid());
        }
        let unit = &input[unit_start..i];
        let Some((pos, mult)) = unit_of(unit) else {
            return Err(format!(
                "unknown unit {} in duration {}",
                go_quote(unit),
                go_quote(input)
            ));
        };
        if pos <= last_unit_pos {
            return Err(invalid());
        }
        last_unit_pos = pos;
        if value > (1u64 << 63) / mult {
            return Err("duration out of range".to_string());
        }
        dur = dur.wrapping_add(value * mult);
        if dur > (1u64 << 63) - 1 {
            return Err("duration out of range".to_string());
        }
    }
    Ok((dur / 1_000_000) as i64)
}

/// model.Duration.String for a millisecond value.
pub fn format_duration(ms: i64) -> String {
    if ms == 0 {
        return "0s".to_string();
    }
    let (sign, mut ms) = if ms < 0 {
        ("-", -(ms as i128))
    } else {
        ("", ms as i128)
    };
    let mut out = String::new();
    let mut unit = |suffix: &str, mult: i128, exact: bool| {
        if exact && ms % mult != 0 {
            return;
        }
        let value = ms / mult;
        if value > 0 {
            out.push_str(&format!("{value}{suffix}"));
            ms -= value * mult;
        }
    };
    unit("y", 1000 * 60 * 60 * 24 * 365, true);
    unit("w", 1000 * 60 * 60 * 24 * 7, true);
    unit("d", 1000 * 60 * 60 * 24, false);
    unit("h", 1000 * 60 * 60, false);
    unit("m", 1000 * 60, false);
    unit("s", 1000, false);
    unit("ms", 1, false);
    format!("{sign}{out}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duration_round_trip_matches_prometheus_common() {
        for (input, ms, formatted) in [
            ("0", 0, "0s"),
            ("1d", 86_400_000, "1d"),
            ("1w", 604_800_000, "1w"),
            ("1y", 31_536_000_000, "1y"),
            ("90d", 7_776_000_000, "90d"),
            ("8d", 691_200_000, "8d"),
            ("1h30m", 5_400_000, "1h30m"),
            ("1m30s500ms", 90_500, "1m30s500ms"),
            ("14d", 1_209_600_000, "2w"),
        ] {
            assert_eq!(parse_duration(input), Ok(ms), "{input}");
            assert_eq!(format_duration(ms), formatted, "{input}");
        }
        assert_eq!(format_duration(-90_000), "-1m30s");
    }

    #[test]
    fn duration_errors_match_prometheus_common() {
        for (input, want) in [
            ("", "empty duration string"),
            ("30", "not a valid duration string: \"30\""),
            ("1s1h", "not a valid duration string: \"1s1h\""),
            ("1h1h", "not a valid duration string: \"1h1h\""),
            ("5x", "unknown unit \"x\" in duration \"5x\""),
            ("h", "not a valid duration string: \"h\""),
            ("1.5h", "unknown unit \".\" in duration \"1.5h\""),
            ("300y", "duration out of range"),
            (
                "99999999999999999999s",
                "not a valid duration string: \"99999999999999999999s\"",
            ),
        ] {
            assert_eq!(parse_duration(input), Err(want.to_string()), "{input}");
        }
    }

    #[test]
    fn legacy_names() {
        assert!(is_valid_legacy_metric_name("job:up:sum"));
        assert!(!is_valid_legacy_metric_name("1abc"));
        assert!(!is_valid_legacy_metric_name("a-b"));
        assert!(!is_valid_legacy_metric_name(""));
        assert!(is_valid_legacy_label_name("_a1"));
        assert!(!is_valid_legacy_label_name("a:b"));
    }

    #[test]
    fn node_positions_follow_yaml_v3() {
        let content = b"groups:\n  - name: g\n    rules:\n      - record: r\n        alert: a\n        expr: up\n---\ngroups:\n  - name: h\n    rules:\n      - alert: x\n        expr: up\n        metadata:\n          type: gauge\n";
        let docs = parse_documents(content).unwrap();
        assert_eq!(docs.len(), 2);
        let first = docs[0].group_nodes();
        assert_eq!(
            first[0].rules[0].record,
            Pos {
                line: 4,
                column: 17
            }
        );
        assert_eq!(
            first[0].rules[0].alert,
            Pos {
                line: 5,
                column: 16
            }
        );
        assert_eq!(
            first[0].rules[0].expr,
            Pos {
                line: 6,
                column: 15
            }
        );
        let second = docs[1].group_nodes();
        assert_eq!(
            second[0].rules[0].alert,
            Pos {
                line: 11,
                column: 16
            }
        );
        assert_eq!(
            second[0].rules[0].metadata,
            Pos {
                line: 14,
                column: 11
            }
        );
        assert_eq!(
            second[0].rules[0].metadata_type,
            Pos {
                line: 14,
                column: 17
            }
        );
        assert_eq!(second[0].rules[0].record, Pos::default());
    }

    #[test]
    fn duration_errors_in_decode_order() {
        let docs = parse_documents(
            b"groups:\n  - name: g\n    rules:\n      - alert: a\n        expr: up\n        for: 30\n    interval: 1x\n",
        )
        .unwrap();
        assert_eq!(
            docs[0].first_duration_error(),
            Some("not a valid duration string: \"30\"".to_string())
        );
        let docs =
            parse_documents(b"groups:\n  - name: g\n    interval: ~\n    rules: []\n").unwrap();
        assert_eq!(docs[0].first_duration_error(), None);
        let docs = parse_documents(b"groups:\n  - name: g\n    interval: \"\"\n").unwrap();
        assert_eq!(
            docs[0].first_duration_error(),
            Some("empty duration string".to_string())
        );
    }
}
