//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/migrate.go.

use serde_yaml::{Mapping, Value};

use crate::env_var::EnvVarNames;

/// Double quotes all matchers in an Alertmanager configuration file, matching
/// upstream's shadow config round trip. Non-matcher sections are copied as raw
/// YAML nodes so secrets and field formatting survive.
pub fn migrate_cfg(cfg: &str) -> Result<String, String> {
    let raw: Value = serde_yaml::from_str(cfg)
        .map_err(|err| format!("failed to load config from YAML: {err}"))?;
    let root = raw
        .as_mapping()
        .ok_or_else(|| "failed to load config from YAML: expected mapping".to_string())?;

    let mut shadow = Mapping::new();
    if let Some(value) = root.get(Value::String("global".into())) {
        if !value.is_null() {
            shadow.insert(Value::String("global".into()), value.clone());
        }
    }
    if let Some(value) = root.get(Value::String("route".into())) {
        if !value.is_null() {
            shadow.insert(
                Value::String("route".into()),
                route_value(value)
                    .map_err(|err| format!("failed to load config from YAML: {err}"))?,
            );
        }
    }
    if let Some(value) = root.get(Value::String("inhibit_rules".into())) {
        if !value.is_null() {
            let rules = inhibit_rules_value(value)
                .map_err(|err| format!("failed to load config from YAML: {err}"))?;
            if !rules.is_empty() {
                shadow.insert(
                    Value::String("inhibit_rules".into()),
                    Value::Sequence(rules),
                );
            }
        }
    }
    if let Some(value) = root.get(Value::String("receivers".into())) {
        if !value.is_null() && !sequence_is_empty(value) {
            shadow.insert(Value::String("receivers".into()), value.clone());
        }
    }
    let templates = root
        .get(Value::String("templates".into()))
        .cloned()
        .unwrap_or_else(|| Value::Sequence(Vec::new()));
    shadow.insert(Value::String("templates".into()), templates);
    if let Some(value) = root.get(Value::String("mute_time_intervals".into())) {
        if !value.is_null() && !sequence_is_empty(value) {
            shadow.insert(Value::String("mute_time_intervals".into()), value.clone());
        }
    }
    if let Some(value) = root.get(Value::String("time_intervals".into())) {
        if !value.is_null() && !sequence_is_empty(value) {
            shadow.insert(Value::String("time_intervals".into()), value.clone());
        }
    }

    let mut yaml = String::new();
    emit_root(&shadow, &mut yaml)?;
    Ok(yaml)
}

/// Upstream's shadow struct encodes route/inhibit rules through typed structs
/// (ambiguous scalars quoted) but copies global/receivers/templates/time
/// intervals as yaml.Nodes, preserving their original scalar style.
fn emit_root(mapping: &Mapping, out: &mut String) -> Result<(), String> {
    for (key, value) in mapping {
        let style = match key.as_str() {
            Some(
                "global" | "receivers" | "templates" | "mute_time_intervals" | "time_intervals",
            ) => ScalarStyle::Raw,
            _ => ScalarStyle::Go,
        };
        out.push_str(&" ".repeat(0));
        emit_scalar(key, ScalarStyle::Go, 0, out)?;
        out.push(':');
        match value {
            Value::Mapping(child) if child.is_empty() => out.push_str(" {}\n"),
            Value::Mapping(child) => {
                out.push('\n');
                emit_mapping(child, 2, style, out)?;
            }
            Value::Sequence(child) if child.is_empty() => out.push_str(" []\n"),
            Value::Sequence(child) => {
                out.push('\n');
                emit_sequence(child, 2, style, out)?;
            }
            _ => {
                out.push(' ');
                emit_scalar(value, style, 2, out)?;
                out.push('\n');
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScalarStyle {
    /// yaml.v3 typed-struct marshaling: ambiguous strings get double quotes.
    Go,
    /// Raw yaml.Node subtrees: serde_yaml's source-like scalar style is closer to
    /// yaml.v3's node encoder for the values that occur in Alertmanager configs.
    Raw,
}

fn emit_mapping(
    mapping: &Mapping,
    indent: usize,
    style: ScalarStyle,
    out: &mut String,
) -> Result<(), String> {
    for (key, value) in mapping {
        out.push_str(&" ".repeat(indent));
        emit_scalar(key, ScalarStyle::Go, indent, out)?;
        out.push(':');
        match value {
            Value::Mapping(child) if child.is_empty() => out.push_str(" {}\n"),
            Value::Mapping(child) => {
                out.push('\n');
                emit_mapping(child, indent + 2, style, out)?;
            }
            Value::Sequence(child) if child.is_empty() => out.push_str(" []\n"),
            Value::Sequence(child) => {
                out.push('\n');
                emit_sequence(child, indent + 2, style, out)?;
            }
            _ => {
                out.push(' ');
                emit_scalar(value, style, indent + 2, out)?;
                out.push('\n');
            }
        }
    }
    Ok(())
}

fn emit_sequence(
    sequence: &[Value],
    indent: usize,
    style: ScalarStyle,
    out: &mut String,
) -> Result<(), String> {
    for value in sequence {
        out.push_str(&" ".repeat(indent));
        out.push('-');
        match value {
            Value::Mapping(child) if child.is_empty() => out.push_str(" {}\n"),
            Value::Mapping(child) => {
                let mut rendered = String::new();
                emit_mapping(child, 0, style, &mut rendered)?;
                let mut lines = rendered.split_inclusive('\n');
                if let Some(first) = lines.next() {
                    out.push(' ');
                    out.push_str(first);
                }
                for line in lines {
                    out.push_str(&" ".repeat(indent + 2));
                    out.push_str(line);
                }
            }
            Value::Sequence(child) if child.is_empty() => out.push_str(" []\n"),
            Value::Sequence(child) => {
                let mut rendered = String::new();
                emit_sequence(child, 0, style, &mut rendered)?;
                let mut lines = rendered.split_inclusive('\n');
                if let Some(first) = lines.next() {
                    out.push(' ');
                    out.push_str(first);
                }
                for line in lines {
                    out.push_str(&" ".repeat(indent + 2));
                    out.push_str(line);
                }
            }
            _ => {
                out.push(' ');
                emit_scalar(value, style, indent + 2, out)?;
                out.push('\n');
            }
        }
    }
    Ok(())
}

fn emit_scalar(
    value: &Value,
    style: ScalarStyle,
    content_indent: usize,
    out: &mut String,
) -> Result<(), String> {
    let rendered = match style {
        ScalarStyle::Go => go_scalar(value)?,
        ScalarStyle::Raw => raw_scalar(value)?,
    };
    let mut lines = rendered.split('\n');
    if let Some(first) = lines.next() {
        out.push_str(first);
    }
    for line in lines {
        out.push('\n');
        if line.is_empty() {
            continue;
        }
        let unindented = line
            .strip_prefix("    ")
            .or_else(|| line.strip_prefix("  "))
            .unwrap_or(line);
        out.push_str(&" ".repeat(content_indent));
        out.push_str(unindented);
    }
    Ok(())
}

fn go_scalar(value: &Value) -> Result<String, String> {
    let mut mapping = Mapping::new();
    mapping.insert(key("k"), value.clone());
    let rendered = mimir_config::yaml_v3_emit::marshal_struct(&Value::Mapping(mapping))?;
    let rest = rendered.strip_prefix("k:").unwrap_or(&rendered);
    let rest = rest.strip_prefix(' ').unwrap_or(rest);
    Ok(rest.strip_suffix('\n').unwrap_or(rest).to_string())
}

fn raw_scalar(value: &Value) -> Result<String, String> {
    let rendered = serde_yaml::to_string(value).map_err(|err| err.to_string())?;
    Ok(rendered.strip_suffix('\n').unwrap_or(&rendered).to_string())
}

fn sequence_is_empty(value: &Value) -> bool {
    value.as_sequence().is_none_or(Vec::is_empty)
}

fn route_value(value: &Value) -> Result<Value, String> {
    let raw = value
        .as_mapping()
        .ok_or_else(|| "route must be a mapping".to_string())?;
    let mut out = Mapping::new();

    if let Some(v) = field(raw, "receiver") {
        if !v.is_null() && v.as_str().is_some_and(|s| !s.is_empty()) {
            out.insert(key("receiver"), v.clone());
        }
    }
    if let Some(v) = field(raw, "group_by") {
        if !v.is_null() && !sequence_is_empty(v) {
            out.insert(key("group_by"), v.clone());
        }
    }
    insert_map_if_nonempty(raw, &mut out, "match");
    insert_map_if_nonempty(raw, &mut out, "match_re");
    if let Some(v) = field(raw, "matchers") {
        let matchers = matchers_value(v)?;
        if !matchers.is_empty() {
            out.insert(
                key("matchers"),
                Value::Sequence(matchers.into_iter().map(Value::String).collect()),
            );
        }
    }
    if let Some(v) = field(raw, "mute_time_intervals") {
        if !v.is_null() && !sequence_is_empty(v) {
            out.insert(key("mute_time_intervals"), v.clone());
        }
    }
    if let Some(v) = field(raw, "active_time_intervals") {
        if !v.is_null() && !sequence_is_empty(v) {
            out.insert(key("active_time_intervals"), v.clone());
        }
    }
    out.insert(
        key("continue"),
        Value::Bool(
            field(raw, "continue")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        ),
    );
    if let Some(v) = field(raw, "routes") {
        if let Some(seq) = v.as_sequence() {
            if !seq.is_empty() {
                let mut routes = Vec::with_capacity(seq.len());
                for route in seq {
                    routes.push(route_value(route)?);
                }
                out.insert(key("routes"), Value::Sequence(routes));
            }
        } else if !v.is_null() {
            return Err("routes must be a sequence".to_string());
        }
    }
    for name in ["group_wait", "group_interval", "repeat_interval"] {
        if let Some(v) = field(raw, name) {
            if !v.is_null() {
                out.insert(key(name), v.clone());
            }
        }
    }
    insert_map_if_nonempty(raw, &mut out, "labels");
    Ok(Value::Mapping(out))
}

fn inhibit_rules_value(value: &Value) -> Result<Vec<Value>, String> {
    let seq = value
        .as_sequence()
        .ok_or_else(|| "inhibit_rules must be a sequence".to_string())?;
    let mut rules = Vec::with_capacity(seq.len());
    for rule in seq {
        let raw = rule
            .as_mapping()
            .ok_or_else(|| "inhibit rule must be a mapping".to_string())?;
        let mut out = Mapping::new();
        if let Some(v) = field(raw, "name") {
            if !v.is_null() && v.as_str().is_some_and(|s| !s.is_empty()) {
                out.insert(key("name"), v.clone());
            }
        }
        insert_map_if_nonempty(raw, &mut out, "source_match");
        insert_map_if_nonempty(raw, &mut out, "source_match_re");
        if let Some(v) = field(raw, "source_matchers") {
            let matchers = matchers_value(v)?;
            if !matchers.is_empty() {
                out.insert(
                    key("source_matchers"),
                    Value::Sequence(matchers.into_iter().map(Value::String).collect()),
                );
            }
        }
        insert_map_if_nonempty(raw, &mut out, "target_match");
        insert_map_if_nonempty(raw, &mut out, "target_match_re");
        if let Some(v) = field(raw, "target_matchers") {
            let matchers = matchers_value(v)?;
            if !matchers.is_empty() {
                out.insert(
                    key("target_matchers"),
                    Value::Sequence(matchers.into_iter().map(Value::String).collect()),
                );
            }
        }
        if let Some(v) = field(raw, "equal") {
            if !v.is_null() && !sequence_is_empty(v) {
                out.insert(key("equal"), v.clone());
            }
        }
        rules.push(Value::Mapping(out));
    }
    Ok(rules)
}

fn insert_map_if_nonempty(raw: &Mapping, out: &mut Mapping, name: &str) {
    if let Some(value) = field(raw, name) {
        if let Some(map) = value.as_mapping() {
            if !map.is_empty() {
                out.insert(key(name), Value::Mapping(map.clone()));
            }
        }
    }
}

fn field<'a>(mapping: &'a Mapping, name: &str) -> Option<&'a Value> {
    mapping.get(Value::String(name.to_string()))
}

fn key(name: &str) -> Value {
    Value::String(name.to_string())
}

#[derive(Clone, Debug)]
struct Matcher {
    name: String,
    value: String,
    match_type: MatchType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum MatchType {
    Equal,
    NotEqual,
    Regex,
    NotRegex,
}

impl MatchType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::Regex => "=~",
            Self::NotRegex => "!~",
        }
    }
}

fn matchers_value(value: &Value) -> Result<Vec<String>, String> {
    let lines = value
        .as_sequence()
        .ok_or_else(|| "matchers must be a sequence".to_string())?;
    let mut matchers = Vec::new();
    for line in lines {
        let line = line
            .as_str()
            .ok_or_else(|| "matcher must be a string".to_string())?;
        matchers.extend(parse_matchers(line)?);
    }
    matchers
        .sort_by(|a, b| (&a.name, &a.value, a.match_type).cmp(&(&b.name, &b.value, b.match_type)));
    Ok(matchers.iter().map(matcher_string).collect())
}

fn matcher_string(matcher: &Matcher) -> String {
    let name_needs_quotes = matcher
        .name
        .chars()
        .any(|c| c.is_whitespace() || "{}!=~,\\\"'\u{60}".contains(c));
    if name_needs_quotes {
        return format!(
            "{}{}{}",
            go_quote(&matcher.name),
            matcher.match_type.as_str(),
            go_quote(&matcher.value)
        );
    }
    format!(
        "{}{}\"{}\"",
        matcher.name,
        matcher.match_type.as_str(),
        open_metrics_escape(&matcher.value)
    )
}

fn open_metrics_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '"' => out.push_str("\\\""),
            _ => out.push(ch),
        }
    }
    out
}

fn go_quote(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn parse_matchers(input: &str) -> Result<Vec<Matcher>, String> {
    let mut s = input.trim();
    if let Some(rest) = s.strip_prefix('{') {
        s = rest;
    }
    if let Some(rest) = s.strip_suffix('}') {
        s = rest;
    }
    let mut matchers = Vec::new();
    for token in split_matcher_tokens(s) {
        if !token.trim().is_empty() {
            matchers.push(parse_matcher(token.trim())?);
        }
    }
    Ok(matchers)
}

fn split_matcher_tokens(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut token = String::new();
    let mut inside_quotes = false;
    let mut escaped = false;
    for ch in input.chars() {
        match ch {
            ',' if !inside_quotes => {
                tokens.push(std::mem::take(&mut token));
            }
            '"' => {
                if !escaped {
                    inside_quotes = !inside_quotes;
                } else {
                    escaped = false;
                }
                token.push(ch);
            }
            '\\' => {
                escaped = !escaped;
                token.push(ch);
            }
            _ => {
                escaped = false;
                token.push(ch);
            }
        }
    }
    if !token.trim().is_empty() {
        tokens.push(token);
    }
    tokens
}

fn parse_matcher(input: &str) -> Result<Matcher, String> {
    let mut rest = input.trim_start();
    let (name, tail) = if let Some(stripped) = rest.strip_prefix('"') {
        let mut escaped = false;
        let mut end = None;
        for (index, ch) in stripped.char_indices() {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                end = Some(index);
                break;
            }
        }
        let end = end.ok_or_else(|| format!("bad matcher format: {input}"))?;
        (
            unescape_matcher(&format!("\"{}\"", &stripped[..end]))?,
            &stripped[end + 1..],
        )
    } else {
        let pos = rest
            .find(|c: char| c.is_whitespace() || c == '=' || c == '!' || c == '~')
            .ok_or_else(|| format!("bad matcher format: {input}"))?;
        let name = rest[..pos].to_string();
        if !valid_classic_label_name(&name) {
            return Err(format!("bad matcher format: {input}"));
        }
        (name, &rest[pos..])
    };
    rest = tail.trim_start();
    let (match_type, tail) = if let Some(tail) = rest.strip_prefix("=~") {
        (MatchType::Regex, tail)
    } else if let Some(tail) = rest.strip_prefix("!~") {
        (MatchType::NotRegex, tail)
    } else if let Some(tail) = rest.strip_prefix("!=") {
        (MatchType::NotEqual, tail)
    } else if let Some(tail) = rest.strip_prefix('=') {
        (MatchType::Equal, tail)
    } else {
        return Err(format!("bad matcher format: {input}"));
    };
    let raw_value = tail.trim_start().trim_end();
    let value = parse_matcher_value(raw_value, input)?;
    Ok(Matcher {
        name,
        value,
        match_type,
    })
}

fn valid_classic_label_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_' || first == ':')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
}

fn parse_matcher_value(raw: &str, input: &str) -> Result<String, String> {
    let mut value = String::new();
    let mut chars = raw.char_indices().peekable();
    let quoted = raw.starts_with('"');
    if quoted {
        chars.next();
    }
    let mut escaped = false;
    let mut closed = !quoted;
    while let Some((_, ch)) = chars.next() {
        if escaped {
            escaped = false;
            match ch {
                'n' => value.push('\n'),
                '"' => value.push('"'),
                '\\' => value.push('\\'),
                other => {
                    value.push('\\');
                    value.push(other);
                }
            }
            continue;
        }
        match ch {
            '\\' => escaped = true,
            '"' if quoted => {
                if chars.peek().is_some() {
                    return Err(format!(
                        "matcher value contains unescaped double quote: {input}"
                    ));
                }
                closed = true;
            }
            '"' => {
                return Err(format!(
                    "matcher value contains unescaped double quote: {input}"
                ))
            }
            _ => value.push(ch),
        }
    }
    if escaped {
        value.push('\\');
    }
    if quoted && !closed {
        return Err(format!(
            "matcher value contains unescaped double quote: {input}"
        ));
    }
    Ok(value)
}

fn unescape_matcher(value: &str) -> Result<String, String> {
    let mut out = String::new();
    let mut escaped = false;
    for ch in value.chars() {
        if escaped {
            out.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

pub fn run(args: Vec<String>, _env: &EnvVarNames) -> Result<(), anyhow::Error> {
    let input = args.first().cloned().unwrap_or_default();
    let content = std::fs::read_to_string(input)?;
    print!("{}", migrate_cfg(&content).map_err(anyhow::Error::msg)?);
    Ok(())
}
