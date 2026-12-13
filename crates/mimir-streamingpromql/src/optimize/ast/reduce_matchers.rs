//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/reduce_matchers.go

use std::collections::HashMap;

use crate::types::LabelMatcher;
use mimir_promql::labels::MatchType;
use mimir_promql::Expr;

pub struct ReduceMatchers;

impl ReduceMatchers {
    pub fn name(&self) -> &str {
        "Reduce matchers"
    }

    pub fn apply_expr(&self, expr: &mut Expr) -> Result<(), String> {
        self.apply_expr_reporting(expr).map(|_| ())
    }

    /// Like [`Self::apply_expr`], returning whether any matcher was dropped.
    pub fn apply_expr_reporting(&self, expr: &mut Expr) -> Result<bool, String> {
        let mut reduced = false;
        self.apply_node(expr, false, &mut reduced)?;
        Ok(reduced)
    }

    fn apply_node(
        &self,
        node: &mut Expr,
        keep_wildcards_for_info_data_selector: bool,
        reduced: &mut bool,
    ) -> Result<(), String> {
        if let Expr::Call(call) = node {
            if call.func.name == "info" {
                if let Some(first) = call.args.0.first_mut() {
                    self.apply_node(first, false, reduced)?;
                }
                if call.args.0.len() == 2 {
                    if let Some(second) = call.args.0.get_mut(1) {
                        self.apply_node(second, true, reduced)?;
                    }
                }
                return Ok(());
            }
        }

        match node {
            Expr::VectorSelector(vs) => {
                let (retained, dropped) =
                    reduce_matchers(&vs.label_matchers, keep_wildcards_for_info_data_selector);
                if !dropped.is_empty() {
                    vs.label_matchers = retained;
                    *reduced = true;
                }
            }
            Expr::MatrixSelector(ms) => {
                if let Expr::VectorSelector(vs) = ms.vector_selector.as_mut() {
                    let (retained, dropped) =
                        reduce_matchers(&vs.label_matchers, keep_wildcards_for_info_data_selector);
                    if !dropped.is_empty() {
                        vs.label_matchers = retained;
                        *reduced = true;
                    }
                }
            }
            _ => {}
        }

        for child in node_children_mut(node) {
            self.apply_node(child, false, reduced)?;
        }
        Ok(())
    }
}

fn node_children_mut(node: &mut Expr) -> Vec<&mut Expr> {
    match node {
        Expr::Aggregate(a) => {
            let mut out = Vec::new();
            if let Some(expr) = &mut a.expr {
                out.push(expr.as_mut());
            }
            if let Some(param) = &mut a.param {
                out.push(param.as_mut());
            }
            out
        }
        Expr::Binary(b) => vec![b.lhs.as_mut(), b.rhs.as_mut()],
        Expr::Call(c) => c.args.0.iter_mut().collect(),
        Expr::MatrixSelector(ms) => vec![ms.vector_selector.as_mut()],
        Expr::Subquery(s) => vec![s.expr.as_mut()],
        Expr::Paren(p) => vec![p.expr.as_mut()],
        Expr::Unary(u) => vec![u.expr.as_mut()],
        Expr::StepInvariant(s) => vec![s.expr.as_mut()],
        Expr::Duration(d) => {
            let mut out = Vec::new();
            if let Some(lhs) = &mut d.lhs {
                out.push(lhs.as_mut());
            }
            if let Some(rhs) = &mut d.rhs {
                out.push(rhs.as_mut());
            }
            out
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => Vec::new(),
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct MatcherKey {
    name: String,
    match_type: MatchType,
    value: String,
}

fn key_of(m: &LabelMatcher) -> MatcherKey {
    MatcherKey {
        name: m.name.clone(),
        match_type: m.match_type,
        value: m.value.clone(),
    }
}

fn dedupe_matchers(ms: &[LabelMatcher]) -> (Vec<LabelMatcher>, Vec<LabelMatcher>) {
    let mut seen: HashMap<MatcherKey, ()> = HashMap::new();
    let mut deduped = Vec::new();
    let mut dropped = Vec::new();
    for m in ms {
        if seen.insert(key_of(m), ()).is_some() {
            dropped.push(m.clone());
        } else {
            deduped.push(m.clone());
        }
    }
    (deduped, dropped)
}

fn build_out_matchers(
    in_matchers: &[LabelMatcher],
    allowed_out_matchers: &[LabelMatcher],
) -> (Vec<LabelMatcher>, Vec<LabelMatcher>) {
    let (deduped, mut dropped) = dedupe_matchers(in_matchers);
    let mut allowed: HashMap<MatcherKey, bool> = HashMap::new();
    for m in allowed_out_matchers {
        allowed.entry(key_of(m)).or_insert(false);
    }

    let mut out = Vec::with_capacity(in_matchers.len());
    for (i, m) in deduped.iter().enumerate() {
        if i == deduped.len() - 1 && out.is_empty() {
            out.push(m.clone());
            continue;
        }
        let key = key_of(m);
        match allowed.get_mut(&key) {
            Some(already) if !*already => {
                out.push(m.clone());
                *already = true;
            }
            _ => dropped.push(m.clone()),
        }
    }
    (out, dropped)
}

fn group_matchers_by_type(ms: &[LabelMatcher]) -> HashMap<MatchType, Vec<LabelMatcher>> {
    let mut out: HashMap<MatchType, Vec<LabelMatcher>> = HashMap::new();
    for m in ms {
        out.entry(m.match_type).or_default().push(m.clone());
    }
    out
}

fn matcher_matches_any_values(matcher: &LabelMatcher, matchers: &[LabelMatcher]) -> bool {
    matchers.iter().any(|m| matcher.matches(&m.value))
}

fn filter_regex_matchers(
    mf: &HashMap<MatchType, Vec<LabelMatcher>>,
    regex_type: MatchType,
    keep_wildcards_for_info_data_selector: bool,
) -> Vec<LabelMatcher> {
    let Some(matchers) = mf.get(&regex_type) else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(matchers.len());
    for m in matchers {
        if !keep_wildcards_for_info_data_selector
            && m.match_type == MatchType::RegexMatch
            && m.value == ".*"
        {
            continue;
        }
        if !matcher_matches_any_values(m, mf.get(&MatchType::Equal).map_or(&[], Vec::as_slice)) {
            out.push(m.clone());
        }
    }
    out
}

fn filter_not_equals_matchers(mf: &HashMap<MatchType, Vec<LabelMatcher>>) -> Vec<LabelMatcher> {
    let mut out = Vec::new();
    let empty = Vec::new();
    let not_regex_matchers = mf.get(&MatchType::RegexNotMatch).unwrap_or(&empty);
    let regex_matchers = mf.get(&MatchType::RegexMatch).unwrap_or(&empty);
    let equals_matchers = mf.get(&MatchType::Equal).unwrap_or(&empty);
    let not_equals_matchers = mf.get(&MatchType::NotEqual).unwrap_or(&empty);

    for m in not_equals_matchers {
        let mut not_regex_excludes_value = false;
        for nr in not_regex_matchers {
            if let Ok(inv) = nr.inverse() {
                if inv.matches(&m.value) {
                    not_regex_excludes_value = true;
                    break;
                }
            }
        }

        let mut positive_regex_excludes_value = false;
        for r in regex_matchers {
            if !r.matches(&m.value) {
                positive_regex_excludes_value = true;
                break;
            }
        }

        let matches_no_equals = !matcher_matches_any_values(m, equals_matchers);

        if !not_regex_excludes_value && !positive_regex_excludes_value && matches_no_equals {
            out.push(m.clone());
        }
    }
    out
}

fn set_reduce_matchers(
    ms: &[LabelMatcher],
    keep_wildcards_for_info_data_selector: bool,
) -> Vec<LabelMatcher> {
    let mut matchers_by_name: HashMap<&str, Vec<LabelMatcher>> = HashMap::new();
    for m in ms {
        matchers_by_name.entry(&m.name).or_default().push(m.clone());
    }

    let mut out = Vec::with_capacity(ms.len());
    // Sorting the names makes the output order deterministic; the upstream uses a map, so
    // the resulting matcher order is not significant (the printer sorts matchers).
    let mut names: Vec<&str> = matchers_by_name.keys().copied().collect();
    names.sort_unstable();
    for name in names {
        let matchers = &matchers_by_name[name];
        let matchers_by_type = group_matchers_by_type(matchers);
        let (equals_matchers, _) = dedupe_matchers(
            matchers_by_type
                .get(&MatchType::Equal)
                .map_or(&[], Vec::as_slice),
        );
        out.extend(equals_matchers.iter().cloned());
        if equals_matchers.len() > 1 {
            continue;
        }
        out.extend(filter_regex_matchers(
            &matchers_by_type,
            MatchType::RegexMatch,
            keep_wildcards_for_info_data_selector,
        ));
        out.extend(filter_not_equals_matchers(&matchers_by_type));
        out.extend(filter_regex_matchers(
            &matchers_by_type,
            MatchType::RegexNotMatch,
            false,
        ));
    }
    out
}

fn reduce_matchers(
    existing: &[LabelMatcher],
    keep_wildcards_for_info_data_selector: bool,
) -> (Vec<LabelMatcher>, Vec<LabelMatcher>) {
    if existing.len() <= 1 {
        return (existing.to_vec(), Vec::new());
    }
    let allowed = set_reduce_matchers(existing, keep_wildcards_for_info_data_selector);
    build_out_matchers(existing, &allowed)
}

impl crate::optimize::AstOptimizationPass for ReduceMatchers {
    fn name(&self) -> &str {
        "Reduce matchers"
    }

    fn apply(&mut self, expression: String) -> Result<String, String> {
        let mut expr = crate::expression::parse_expression(&expression)?;
        self.apply_expr(&mut expr)?;
        Ok(expr.to_string())
    }
}
