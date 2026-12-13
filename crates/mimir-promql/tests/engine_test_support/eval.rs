//! Evaluation driver for the promql test format.

use std::sync::Arc;

use regex::Regex;

use mimir_promql::engine::{
    Annotations, Engine, EngineError, EvalSample, Queryable, Scalar, Value, Vector,
};
use mimir_promql::Parser;

use super::compare::compare_result;
use super::histogram::{append_custom_histograms, merge_loaded_series};
use super::{
    build_queryable, parse_commands, parser_options, test_engine, Command, EvalCommand,
    ExpectMatch, LoadedSeries,
};

fn validate_expected_annotations(
    expr: &str,
    expected: &[ExpectMatch],
    actual: &[String],
    line: usize,
    kind: &str,
) -> Result<(), String> {
    if expected.is_empty() {
        return Ok(());
    }
    if actual.is_empty() {
        return Err(format!(
            "expected {kind} annotations but none were found for query {expr:?} (line {line})"
        ));
    }
    for e in expected {
        if !actual.iter().any(|a| e.matches(a)) {
            return Err(format!(
                "expected {kind} annotation matching {:?} for query {expr:?} (line {line}), found {actual:?}",
                e.message
                    .clone()
                    .or_else(|| e.regex.as_ref().map(|r| r.as_str().to_string()))
                    .unwrap_or_default()
            ));
        }
    }
    for a in actual {
        if !expected.iter().any(|e| e.matches(a)) {
            return Err(format!(
                "unexpected {kind} annotation {a:?} found for query {expr} (line {line})"
            ));
        }
    }
    Ok(())
}

fn check_annotations(
    cmd: &EvalCommand,
    annos: &mut Annotations,
    query: &str,
) -> Result<(), String> {
    let (warn_count, info_count) = annos.count_warnings_and_info();
    if cmd.warn && warn_count == 0 {
        return Err(format!(
            "expected warnings evaluating query {:?} (line {}) but got none",
            cmd.expr, cmd.line
        ));
    }
    if cmd.info && info_count == 0 {
        return Err(format!(
            "expected info annotations evaluating query {:?} (line {}) but got none",
            cmd.expr, cmd.line
        ));
    }
    let (warnings, infos) = annos.as_strings(query, 0, 0);
    validate_expected_annotations(
        query,
        &cmd.expected_annotations.warn,
        &warnings,
        cmd.line,
        "warn",
    )?;
    validate_expected_annotations(
        query,
        &cmd.expected_annotations.info,
        &infos,
        cmd.line,
        "info",
    )?;
    if cmd.expected_annotations.no_warn && !warnings.is_empty() {
        return Err(format!(
            "unexpected warning annotations evaluating query {:?} (line {}): {:?}",
            cmd.expr, cmd.line, warnings
        ));
    }
    if cmd.expected_annotations.no_info && !infos.is_empty() {
        return Err(format!(
            "unexpected info annotations evaluating query {:?} (line {}): {:?}",
            cmd.expr, cmd.line, infos
        ));
    }
    Ok(())
}

fn check_expected_failure(cmd: &EvalCommand, err: &EngineError) -> Result<(), String> {
    let actual = err.to_string();
    if let Some(expected) = &cmd.expected_fail_message {
        if expected != &actual {
            return Err(format!(
                "expected error {expected:?} evaluating query {:?} (line {}), but got: {actual}",
                cmd.expr, cmd.line
            ));
        }
    }
    if let Some(pattern) = &cmd.expected_fail_regexp {
        let re = Regex::new(pattern).map_err(|e| e.to_string())?;
        if !re.is_match(&actual) {
            return Err(format!(
                "expected error matching pattern {pattern:?} evaluating query {:?} (line {}), but got: {actual}",
                cmd.expr, cmd.line
            ));
        }
    }
    if let Some(expected) = cmd.expected_annotations.fail.first() {
        if !expected.matches(&actual) {
            return Err(format!(
                "expected error matching {:?} evaluating query {:?} (line {}), but got: {actual}",
                expected
                    .message
                    .clone()
                    .or_else(|| expected.regex.as_ref().map(|r| r.as_str().to_string()))
                    .unwrap_or_default(),
                cmd.expr,
                cmd.line
            ));
        }
    }
    Ok(())
}

fn at_modifier_unsafe(name: &str) -> bool {
    matches!(
        name,
        "days_in_month"
            | "day_of_month"
            | "day_of_week"
            | "day_of_year"
            | "end"
            | "hour"
            | "minute"
            | "month"
            | "year"
            | "predict_linear"
            | "range"
            | "start"
            | "step"
            | "time"
            | "timestamp"
    )
}

fn set_at_modifier(expr: &mut mimir_promql::Expr, eval_ms: i64, in_subquery: bool) {
    match expr {
        mimir_promql::Expr::VectorSelector(vs) => {
            if !in_subquery && vs.timestamp.is_none() {
                vs.timestamp = Some(eval_ms);
            }
        }
        mimir_promql::Expr::MatrixSelector(m) => {
            set_at_modifier(&mut m.vector_selector, eval_ms, in_subquery)
        }
        mimir_promql::Expr::Subquery(s) => {
            if !in_subquery && s.timestamp.is_none() {
                s.timestamp = Some(eval_ms);
            }
            set_at_modifier(&mut s.expr, eval_ms, true);
        }
        mimir_promql::Expr::Paren(p) => set_at_modifier(&mut p.expr, eval_ms, in_subquery),
        mimir_promql::Expr::Unary(u) => set_at_modifier(&mut u.expr, eval_ms, in_subquery),
        mimir_promql::Expr::Binary(b) => {
            set_at_modifier(&mut b.lhs, eval_ms, in_subquery);
            set_at_modifier(&mut b.rhs, eval_ms, in_subquery);
        }
        mimir_promql::Expr::Aggregate(a) => {
            if let Some(e) = &mut a.expr {
                set_at_modifier(e, eval_ms, in_subquery);
            }
            if let Some(p) = &mut a.param {
                set_at_modifier(p, eval_ms, in_subquery);
            }
        }
        mimir_promql::Expr::Call(c) => {
            for arg in &mut c.args.0 {
                set_at_modifier(arg, eval_ms, in_subquery);
            }
        }
        mimir_promql::Expr::StepInvariant(s) => set_at_modifier(&mut s.expr, eval_ms, in_subquery),
        _ => {}
    }
}

fn at_modifier_test_cases(expr_str: &str, eval_ms: i64) -> Result<Vec<(String, i64)>, String> {
    let parser = mimir_promql::new_parser(parser_options());
    let (expr, err) = parser.parse_expr(expr_str);
    if let Err(e) = err {
        return Err(e.error_string());
    }
    let mut expr = expr.ok_or_else(|| "no expression".to_string())?;
    let mut contains_non_step_invariant = false;
    mimir_promql::inspect(&expr.clone(), |node, _path| {
        if let mimir_promql::Expr::Call(c) = node {
            if at_modifier_unsafe(&c.func.name) {
                contains_non_step_invariant = true;
            }
        }
        Ok(())
    });
    if contains_non_step_invariant {
        return Ok(Vec::new());
    }
    set_at_modifier(&mut expr, eval_ms, false);
    let new_expr = expr.to_string();
    let additional = if eval_ms == 0 {
        vec![-1000, 0, 1000]
    } else {
        vec![-10 * eval_ms, 0, eval_ms / 5, eval_ms, 10 * eval_ms]
    };
    Ok(additional
        .into_iter()
        .map(|et| (new_expr.clone(), et))
        .collect())
}

fn run_instant_query(
    engine: &Engine,
    queryable: Arc<dyn Queryable>,
    expr: &str,
    eval_ms: i64,
    cmd: &EvalCommand,
) -> Result<(), String> {
    let q = match engine.new_instant_query(queryable.clone(), None, expr, eval_ms) {
        Ok(q) => q,
        Err(err) => {
            if cmd.is_fail() && check_expected_failure(cmd, &err).is_ok() {
                return Ok(());
            }
            return Err(format!(
                "error creating instant query for {expr:?} (line {}): {err}",
                cmd.line
            ));
        }
    };
    let mut res = q.exec();
    if let Some(err) = res.error() {
        if cmd.is_fail() {
            check_expected_failure(cmd, &err)?;
            return Ok(());
        }
        return Err(format!(
            "error evaluating query {expr:?} (line {}): {err}",
            cmd.line
        ));
    }
    if cmd.is_fail() {
        return Err(format!(
            "expected error evaluating query {expr:?} (line {}) but got none",
            cmd.line
        ));
    }
    check_annotations(cmd, &mut res.warnings, expr)?;
    let value = res.value.clone().ok_or("no result value")?;
    compare_result(cmd, &value)
        .map_err(|e| format!("error in eval {expr} (line {}): {e}", cmd.line))?;
    if cmd.exclude_from_range_query {
        return Ok(());
    }
    if Regex::new(r"(start|end|range|step)()")
        .unwrap()
        .is_match(expr)
    {
        return Ok(());
    }
    let q = engine
        .new_range_query(
            queryable,
            None,
            expr,
            eval_ms - 60_000,
            eval_ms + 60_000,
            60_000,
        )
        .map_err(|e| {
            format!(
                "error creating range query for {expr:?} (line {}): {e}",
                cmd.line
            )
        })?;
    let range_res = q.exec();
    if let Some(err) = range_res.error() {
        return Err(format!(
            "error evaluating query {expr:?} (line {}) in range mode: {err}",
            cmd.line
        ));
    }
    if cmd.is_ordered() {
        return Ok(());
    }
    let Value::Matrix(mat) = range_res.value.clone().ok_or("no range result")? else {
        return Err("range query did not return a matrix".to_string());
    };
    let mut vec = Vector::new();
    for s in &mat {
        if let Some(f) = s.floats.iter().find(|p| p.t == eval_ms) {
            vec.push(EvalSample::float(s.metric.clone(), f.t, f.f));
        }
        if let Some(h) = s.histograms.iter().find(|p| p.t == eval_ms) {
            vec.push(EvalSample::histogram(s.metric.clone(), h.t, h.h.clone()));
        }
    }
    let synthesized = if matches!(value, Value::Scalar(_)) {
        Value::Scalar(Scalar {
            t: eval_ms,
            v: vec.first().map(|s| s.f).unwrap_or(f64::NAN),
        })
    } else {
        Value::Vector(vec)
    };
    compare_result(cmd, &synthesized)
        .map_err(|e| format!("error in eval {expr} (line {}) range mode: {e}", cmd.line))
}

fn exec_range_eval(
    engine: &Engine,
    queryable: Arc<dyn Queryable>,
    cmd: &EvalCommand,
) -> Result<(), String> {
    let q = match engine.new_range_query(
        queryable,
        None,
        &cmd.expr,
        cmd.start_ms,
        cmd.end_ms,
        cmd.step_ms,
    ) {
        Ok(q) => q,
        Err(err) => {
            if cmd.is_fail() && check_expected_failure(cmd, &err).is_ok() {
                return Ok(());
            }
            return Err(format!(
                "error creating range query for {:?} (line {}): {err}",
                cmd.expr, cmd.line
            ));
        }
    };
    let mut res = q.exec();
    if let Some(err) = res.error() {
        if cmd.is_fail() {
            return check_expected_failure(cmd, &err);
        }
        return Err(format!(
            "error evaluating query {:?} (line {}): {err}",
            cmd.expr, cmd.line
        ));
    }
    if cmd.is_fail() {
        return Err(format!(
            "expected error evaluating query {:?} (line {}) but got none",
            cmd.expr, cmd.line
        ));
    }
    check_annotations(cmd, &mut res.warnings, &cmd.expr)?;
    let value = res.value.clone().ok_or("no result value")?;
    compare_result(cmd, &value)
        .map_err(|e| format!("error in eval {} (line {}): {e}", cmd.expr, cmd.line))
}

fn run_eval(
    engine: &Engine,
    queryable: Arc<dyn Queryable>,
    cmd: &EvalCommand,
) -> Result<(), String> {
    if cmd.is_range {
        return exec_range_eval(engine, queryable, cmd);
    }
    let mut queries = vec![(cmd.expr.clone(), cmd.eval_ms())];
    queries.extend(at_modifier_test_cases(&cmd.expr, cmd.eval_ms())?);
    for (expr, eval_ms) in queries {
        run_instant_query(engine, queryable.clone(), &expr, eval_ms, cmd)?;
    }
    Ok(())
}

pub fn run_file(path: &str) -> Result<(), String> {
    run_file_with_engine(path, &test_engine())
}

pub fn run_file_with_engine(path: &str, engine: &Engine) -> Result<(), String> {
    let content = std::fs::read_to_string(path).map_err(|e| format!("read {path}: {e}"))?;
    let cmds = parse_commands(&content)?;
    let mut loaded: Vec<LoadedSeries> = Vec::new();
    let mut queryable = build_queryable(&loaded);
    for cmd in &cmds {
        match cmd {
            Command::Clear => {
                loaded.clear();
                queryable = build_queryable(&loaded);
            }
            Command::Load { with_nhcb, series } => {
                let mut incoming = series.clone();
                if *with_nhcb {
                    let mut converted = Vec::new();
                    append_custom_histograms(series, &mut converted)?;
                    incoming.extend(converted);
                }
                merge_loaded_series(&mut loaded, incoming).map_err(|e| format!("load: {e}"))?;
                queryable = build_queryable(&loaded);
            }
            Command::Eval(eval) => run_eval(engine, queryable.clone(), eval)
                .map_err(|e| format!("{path}:{}: {e}", eval.line))?,
        }
    }
    Ok(())
}
