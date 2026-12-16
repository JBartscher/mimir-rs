#![allow(clippy::unwrap_used)]
use std::collections::BTreeMap;

use mimirtool::printer::Printer;
use mimirtool::rules::rwrulefmt::RuleGroup;

const ITEMS: [(&str, &str); 4] = [
    ("test-namespace-1", "test-rulegroup-a"),
    ("test-namespace-1", "test-rulegroup-b"),
    ("test-namespace-2", "test-rulegroup-c"),
    ("test-namespace-2", "test-rulegroup-d"),
];
const JSON_OUTPUT: &str = r#"[{"namespace":"test-namespace-1","rulegroup":"test-rulegroup-a"},{"namespace":"test-namespace-1","rulegroup":"test-rulegroup-b"},{"namespace":"test-namespace-2","rulegroup":"test-rulegroup-c"},{"namespace":"test-namespace-2","rulegroup":"test-rulegroup-d"}]"#;
const YAML_OUTPUT: &str = "- namespace: test-namespace-1
  rulegroup: test-rulegroup-a
- namespace: test-namespace-1
  rulegroup: test-rulegroup-b
- namespace: test-namespace-2
  rulegroup: test-rulegroup-c
- namespace: test-namespace-2
  rulegroup: test-rulegroup-d
";
const TAB_OUTPUT: &str = "Namespace        | Rule Group
test-namespace-1 | test-rulegroup-a
test-namespace-1 | test-rulegroup-b
test-namespace-2 | test-rulegroup-c
test-namespace-2 | test-rulegroup-d
";

fn token(format: &str, text: &str) -> String {
    format!("{format}{text}[0m")
}

fn colored_json() -> String {
    let q = char::from(34);
    let text = "[37m";
    let name = "[1m[37m";
    let string = "[1m[1m[36m";
    let mut out = token(text, "[{");
    for (index, (namespace, group)) in ITEMS.iter().enumerate() {
        out.push_str(&token(name, &format!("{q}namespace{q}")));
        out.push_str(&token(text, ":"));
        out.push_str(&token(string, &format!("{q}{namespace}{q}")));
        out.push_str(&token(text, ","));
        out.push_str(&token(name, &format!("{q}rulegroup{q}")));
        out.push_str(&token(text, ":"));
        out.push_str(&token(string, &format!("{q}{group}{q}")));
        if index == ITEMS.len() - 1 {
            out.push_str(&token(text, "}]"));
        } else {
            out.push_str(&token(text, "},{"));
        }
    }
    out
}

fn colored_yaml() -> String {
    let text = "[37m";
    let name = "[1m[37m";
    let mut out = String::new();
    for (namespace, group) in ITEMS {
        out.push_str(&token(text, "- "));
        out.push_str(&token(name, "namespace"));
        out.push_str(&token(text, ":"));
        out.push_str(&token(text, " "));
        out.push_str(&token(text, namespace));
        out.push_str(&token(text, ""));
        out.push('\n');
        out.push_str(&token(text, "  "));
        out.push_str(&token(name, "rulegroup"));
        out.push_str(&token(text, ":"));
        out.push_str(&token(text, " "));
        out.push_str(&token(text, group));
        out.push_str(&token(text, ""));
        out.push('\n');
    }
    out
}

fn rules() -> BTreeMap<String, Vec<RuleGroup>> {
    let mut rules = BTreeMap::new();
    for (namespace, group) in ITEMS {
        rules
            .entry(namespace.to_string())
            .or_insert_with(Vec::new)
            .push(RuleGroup {
                name: group.to_string(),
                ..Default::default()
            });
    }
    rules
}

// Upstream: pkg/mimirtool/printer/printer_test.go::TestPrintRuleSet
#[allow(non_snake_case)]
#[test]
fn TestPrintRuleSet() {
    let cases = [
        (true, false, false, "json", JSON_OUTPUT.to_string()),
        (false, false, true, "json", colored_json()),
        (false, false, false, "json", JSON_OUTPUT.to_string()),
        (false, true, false, "json", colored_json()),
        (true, false, false, "yaml", YAML_OUTPUT.to_string()),
        (false, false, true, "yaml", colored_yaml()),
        (false, true, false, "yaml", colored_yaml()),
        (true, true, true, "yaml", colored_yaml()),
        (false, false, false, "yaml", YAML_OUTPUT.to_string()),
        (true, false, false, "table", TAB_OUTPUT.to_string()),
    ];
    for (disable, force, tty, format, expected) in cases {
        let mut out = Vec::new();
        Printer::new(disable, force, tty)
            .print_rule_set(&rules(), format, &mut out)
            .unwrap();
        assert_eq!(expected, String::from_utf8(out).unwrap(), "{format}");
    }
}
