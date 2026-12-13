// Real promqltest runner for the ported comparison suites.
//
// Ported from github.com/grafana/mimir/pkg/streamingpromql/comparisons/comparisons_test.go
// and github.com/prometheus/prometheus/promql/promqltest/test.go.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mimir_promql::labels::{Labels, LabelsBuilder};
use mimir_promql::{new_parser, Parser};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use regex::Regex;

use mimir_streamingpromql::engine::{Engine, EngineOptions, QueryLimits};
use mimir_streamingpromql::operators::selectors::{
    MemorySeries, MemoryStorage, Storage, StorageSample,
};
use mimir_streamingpromql::result::{PromString, QueryResult, Sample, Scalar, Series, Value};
use mimir_streamingpromql::testutils::assert_histograms_match;
use mimir_streamingpromql::types::{FPoint, HPoint};

const EPSILON: f64 = 1e-6;

#[derive(Clone, Debug)]
enum EvalKind {
    Instant { at_ms: i64 },
    Range { start_ms: i64, end_ms: i64, step_ms: i64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Normal,
    Fail,
    Warn,
    Info,
    Ordered,
}

#[derive(Clone, Debug)]
struct ExpectCmd {
    message: Option<String>,
    regex: Option<Regex>,
}

impl ExpectCmd {
    fn any() -> Self {
        Self { message: None, regex: Some(Regex::new("^.*$").unwrap()) }
    }

    fn matches(&self, actual: &str) -> bool {
        if let Some(regex) = &self.regex {
            regex.is_match(actual)
        } else {
            self.message.as_deref() == Some(actual)
        }
    }
}

#[derive(Clone, Debug, Default)]
struct Expectations {
    ordered: bool,
    fail: bool,
    warn: Vec<ExpectCmd>,
    no_warn: bool,
    info: Vec<ExpectCmd>,
    no_info: bool,
    fail_match: Option<ExpectCmd>,
    fail_message: Option<String>,
    fail_regex: Option<Regex>,
    expected_string: Option<String>,
    range_vector: Option<(i64, i64, i64)>,
    metrics: Vec<ExpectedSeries>,
    scalar: Option<f64>,
}

#[derive(Clone, Debug)]
struct ExpectedSeries {
    metric: Labels,
    values: Vec<ExpectedValue>,
    position: usize,
}

#[derive(Clone, Debug)]
struct ExpectedHistogram {
    histogram: Arc<FloatHistogram>,
    counter_reset_hint_set: bool,
}

#[derive(Clone, Debug)]
enum ExpectedValue {
    Omitted,
    Float(f64),
    Histogram(ExpectedHistogram),
}

#[derive(Clone, Debug)]
struct EvalCase {
    file: PathBuf,
    line: usize,
    expression: String,
    kind: EvalKind,
    mode: Mode,
    expectations: Expectations,
}

#[derive(Clone, Debug)]
struct LoadBlock {
    interval_ms: i64,
    with_nhcb: bool,
    lines: Vec<String>,
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
enum Command {
    Clear,
    Load(LoadBlock),
    Eval(EvalCase),
}

pub fn run_upstream_test_cases() {
    run_dir(&testdata_root().join("upstream"), false);
}

pub fn run_our_test_cases() {
    run_dir(&testdata_root().join("ours"), true);
    run_dir(&testdata_root().join("ours-only"), false);
}

fn testdata_root() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/testdata");
    assert!(root.is_dir(), "missing streamingpromql testdata {}", root.display());
    root
}

fn run_dir(dir: &Path, alternate_delayed_name_removal: bool) {
    let factory: EngineFactory = &default_engine;
    run_dir_with(dir, alternate_delayed_name_removal, factory, &|_, script| Ok(script.to_string()));
}

type EngineFactory<'a> = &'a dyn Fn(bool) -> Result<Engine, String>;

fn default_engine(delayed_name_removal: bool) -> Result<Engine, String> {
    Engine::new(
        EngineOptions {
            enable_per_step_stats: true,
            ..EngineOptions::default()
        },
        QueryLimits {
            enable_delayed_name_removal: delayed_name_removal,
            ..QueryLimits::default()
        },
    )
}

/// Runs every `.test` script of `dir` on engines made by `engine_factory`; `transform` may
/// rewrite a script (given its path relative to `dir`) before it is parsed.
#[allow(dead_code)]
fn run_dir_with(
    dir: &Path,
    alternate_delayed_name_removal: bool,
    engine_factory: EngineFactory,
    transform: &dyn Fn(&Path, &str) -> Result<String, String>,
) {
    let failures = collect_dir_failures(dir, alternate_delayed_name_removal, engine_factory, transform);
    if !failures.is_empty() {
        panic!("{} failure(s):
{}", failures.len(), failures.join("

"));
    }
}

/// Like `run_dir_with`, but returns one message per failing script instead of panicking.
#[allow(dead_code)]
fn collect_dir_failures(
    dir: &Path,
    alternate_delayed_name_removal: bool,
    engine_factory: EngineFactory,
    transform: &dyn Fn(&Path, &str) -> Result<String, String>,
) -> Vec<String> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap_or_else(|err| panic!("reading {}: {err}", dir.display()))
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("test"))
        .collect();
    if let Ok(filter) = std::env::var("TEST_FILE_FILTER") {
        files.retain(|f| f.to_string_lossy().contains(&filter));
    }
    files.sort();
    assert!(!files.is_empty(), "no .test files in {}", dir.display());

    let mut failures = Vec::new();
    for file in files {
        let script = fs::read_to_string(&file).unwrap();
        let relative = file.strip_prefix(dir).unwrap_or(&file);
        let script = match transform(relative, &script) {
            Ok(script) => script,
            Err(error) => {
                failures.push(format!("{}: {error}", file.display()));
                continue;
            }
        };
        let commands = match parse_script(&file, &script) {
            Ok(commands) => commands,
            Err(error) => {
                failures.push(format!("{}: parse error: {error}", file.display()));
                continue;
            }
        };
        let delayed_name_removal = !alternate_delayed_name_removal
            || file
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    name.contains("name_label_dropping")
                        || name.contains("delayed_name_removal_enabled")
                });
        if let Err(error) = run_commands(&commands, delayed_name_removal, engine_factory) {
            failures.push(format!("{}: {error}", file.display()));
        }
    }
    failures
}

fn parse_script(file: &Path, script: &str) -> Result<Vec<Command>, String> {
    let lines: Vec<String> = script
        .lines()
        .map(|line| {
            let trimmed = line.trim();
            if trimmed.starts_with('#') {
                String::new()
            } else {
                trimmed.to_string()
            }
        })
        .collect();
    let mut commands = Vec::new();
    let mut i = 0;
    while i < lines.len() {
        let line = &lines[i];
        if line.is_empty() {
            i += 1;
            continue;
        }
        let first = line.split_whitespace().next().unwrap_or_default();
        if first.eq_ignore_ascii_case("clear") {
            commands.push(Command::Clear);
            i += 1;
            continue;
        }
        if first.to_ascii_lowercase().starts_with("load") {
            let (with_nhcb, interval) = parse_load_header(line)?;
            let mut block_lines = Vec::new();
            i += 1;
            while i < lines.len() && !lines[i].is_empty() {
                block_lines.push(lines[i].clone());
                i += 1;
            }
            commands.push(Command::Load(LoadBlock {
                interval_ms: interval,
                with_nhcb,
                lines: block_lines,
            }));
            continue;
        }
        if first.to_ascii_lowercase().starts_with("eval") {
            let (mut eval, next) = parse_eval(file, &lines, i)?;
            i = next;
            let mut expected_lines = Vec::new();
            while i < lines.len() && !lines[i].is_empty() {
                expected_lines.push(lines[i].clone());
                i += 1;
            }
            parse_expected(&mut eval, &expected_lines)?;
            commands.push(Command::Eval(eval));
            continue;
        }
        return Err(format!("line {}: invalid command {line:?}", i + 1));
    }
    Ok(commands)
}

fn parse_load_header(line: &str) -> Result<(bool, i64), String> {
    let mut parts = line.split_whitespace();
    let command = parts.next().unwrap();
    let interval = parts
        .next()
        .ok_or_else(|| format!("invalid load command {line:?}"))?;
    let with_nhcb = command.eq_ignore_ascii_case("load_with_nhcb");
    if !with_nhcb && !command.eq_ignore_ascii_case("load") {
        return Err(format!("invalid load command {line:?}"));
    }
    Ok((with_nhcb, parse_duration_ms(interval)?))
}

fn parse_eval(file: &Path, lines: &[String], index: usize) -> Result<(EvalCase, usize), String> {
    let line = &lines[index];
    let (head, expression) = line
        .split_once(char::is_whitespace)
        .ok_or_else(|| format!("invalid eval line {line:?}"))?;
    let mut mode = Mode::Normal;
    match head.to_ascii_lowercase().as_str() {
        "eval" => {}
        "eval_fail" => mode = Mode::Fail,
        "eval_warn" => mode = Mode::Warn,
        "eval_info" => mode = Mode::Info,
        "eval_ordered" => mode = Mode::Ordered,
        _ => return Err(format!("invalid eval command {head:?}")),
    }
    let expression = expression.trim_start();
    let (kind, expression) = if let Some(rest) = expression.strip_prefix("instant") {
        let rest = rest.trim_start();
        let (at, expr) = if let Some(rest) = rest.strip_prefix("at") {
            let rest = rest.trim_start();
            split_two(rest)?
        } else {
            ("0", rest)
        };
        (
            EvalKind::Instant { at_ms: parse_duration_ms(at)? },
            expr.trim().to_string(),
        )
    } else if let Some(rest) = expression.strip_prefix("range") {
        let rest = rest
            .trim_start()
            .strip_prefix("from")
            .ok_or_else(|| format!("invalid range eval {line:?}"))?
            .trim_start();
        let (start, rest) = split_two(rest)?;
        let rest = rest
            .trim_start()
            .strip_prefix("to")
            .ok_or_else(|| format!("invalid range eval {line:?}"))?
            .trim_start();
        let (end, rest) = split_two(rest)?;
        let rest = rest
            .trim_start()
            .strip_prefix("step")
            .ok_or_else(|| format!("invalid range eval {line:?}"))?
            .trim_start();
        let (step, expr) = split_two(rest)?;
        (
            EvalKind::Range {
                start_ms: parse_duration_ms(start)?,
                end_ms: parse_duration_ms(end)?,
                step_ms: parse_duration_ms(step)?,
            },
            expr.trim().to_string(),
        )
    } else {
        return Err(format!("invalid eval command {line:?}"));
    };
    Ok((
        EvalCase {
            file: file.to_path_buf(),
            line: index + 1,
            expression,
            kind,
            mode,
            expectations: Expectations::default(),
        },
        index + 1,
    ))
}

fn split_two(input: &str) -> Result<(&str, &str), String> {
    input
        .split_once(char::is_whitespace)
        .ok_or_else(|| format!("expected two fields in {input:?}"))
}

fn parse_expected(eval: &mut EvalCase, lines: &[String]) -> Result<(), String> {
    let mut position = 0;
    for (offset, line) in lines.iter().enumerate() {
        if let Some(rest) = line.strip_prefix("expect range vector from ") {
            let (start, rest) = split_two(rest)?;
            let rest = rest
                .trim_start()
                .strip_prefix("to")
                .ok_or_else(|| "invalid expect range vector".to_string())?;
            let (end, step) = split_two(rest.trim_start())?;
            let step = step
                .trim_start()
                .strip_prefix("step")
                .ok_or_else(|| "invalid expect range vector".to_string())?;
            eval.expectations.range_vector = Some((
                parse_duration_ms(start)?,
                parse_duration_ms(end)?,
                parse_duration_ms(step.trim())?,
            ));
            continue;
        }
        if let Some(rest) = line.strip_prefix("expect string") {
            let value = rest.trim();
            if value.is_empty()
                || !(value.starts_with('"') || value.starts_with('\u{60}'))
            {
                return Err(format!(
                    "line {}: expected string literal",
                    eval.line + offset + 1
                ));
            }
            eval.expectations.expected_string = Some(parse_quoted(value)?);
            continue;
        }
        if let Some(rest) = line.strip_prefix("expect ") {
            parse_expect_command(eval, rest.trim())?;
            continue;
        }
        if let Some(rest) = line.strip_prefix("expected_fail_message") {
            eval.expectations.fail_message = Some(rest.trim().to_string());
            continue;
        }
        if let Some(rest) = line.strip_prefix("expected_fail_regexp") {
            eval.expectations.fail_regex =
                Some(Regex::new(rest.trim()).map_err(|err| err.to_string())?);
            continue;
        }
        if let Some(value) = parse_number(line)? {
            if eval.expectations.scalar.is_some() {
                return Err(format!(
                    "line {}: multiple scalar expectations",
                    eval.line + offset + 1
                ));
            }
            eval.expectations.scalar = Some(value);
            continue;
        }
        let (metric, values) = parse_series_values(line)?;
        eval.expectations.metrics.push(ExpectedSeries {
            metric,
            values,
            position,
        });
        position += 1;
    }
    Ok(())
}

fn parse_expect_command(eval: &mut EvalCase, input: &str) -> Result<(), String> {
    let (kind, rest) = input
        .split_once(char::is_whitespace)
        .map(|(kind, rest)| (kind, Some(rest.trim())))
        .unwrap_or((input, None));
    let matcher = match rest {
        None => ExpectCmd::any(),
        Some(rest) => {
            let (mode, text) = rest
                .split_once(':')
                .ok_or_else(|| format!("invalid expect directive {input:?}"))?;
            match mode.trim() {
                "msg" => ExpectCmd {
                    message: Some(text.trim().to_string()),
                    regex: None,
                },
                "regex" => ExpectCmd {
                    message: None,
                    regex: Some(Regex::new(text.trim()).map_err(|err| err.to_string())?),
                },
                other => return Err(format!("invalid expect match type {other:?}")),
            }
        }
    };
    match kind {
        "ordered" => {
            eval.expectations.ordered = true;
        }
        "fail" => {
            eval.expectations.fail = true;
            eval.expectations.fail_match = Some(matcher);
        }
        "warn" => eval.expectations.warn.push(matcher),
        "no_warn" => eval.expectations.no_warn = true,
        "info" => eval.expectations.info.push(matcher),
        "no_info" => eval.expectations.no_info = true,
        _ => return Err(format!("invalid expect directive {input:?}")),
    }
    Ok(())
}

fn parse_number(line: &str) -> Result<Option<f64>, String> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed == "+Inf" || trimmed == "Inf" {
        return Ok(Some(f64::INFINITY));
    }
    if trimmed == "-Inf" {
        return Ok(Some(f64::NEG_INFINITY));
    }
    if trimmed == "NaN" {
        return Ok(Some(f64::NAN));
    }
    match trimmed.parse::<f64>() {
        Ok(value) => Ok(Some(value)),
        Err(_) => Ok(None),
    }
}

fn parse_series_values(line: &str) -> Result<(Labels, Vec<ExpectedValue>), String> {
    let parser = test_parser();
    let (labels, values, result) = parser.parse_series_desc(line);
    result.map_err(|error| format!("{error:?}"))?;
    let labels = labels.ok_or_else(|| format!("series has no labels: {line:?}"))?;
    let values = values.ok_or_else(|| format!("series has no values: {line:?}"))?;
    let values = values
        .into_iter()
        .map(|value| {
            if value.omitted {
                ExpectedValue::Omitted
            } else if let Some(histogram) = value.histogram {
                ExpectedValue::Histogram(ExpectedHistogram {
                    histogram: Arc::new(convert_histogram(histogram)),
                    counter_reset_hint_set: value.counter_reset_hint_set,
                })
            } else {
                ExpectedValue::Float(value.value)
            }
        })
        .collect();
    Ok((labels, values))
}

fn parse_quoted(input: &str) -> Result<String, String> {
    let input = input.trim();
    let quote = input.chars().next().unwrap_or_default();
    if input.len() < 2
        || !matches!(quote, '"' | '`')
        || !input.ends_with(quote)
    {
        return Err(format!("invalid quoted string {input:?}"));
    }
    let mut out = String::new();
    let mut chars = input[1..input.len() - 1].chars();
    if quote == '`' {
        return Ok(chars.collect());
    }
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('\\') => out.push('\\'),
            Some('"') => out.push('"'),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => return Err(format!("invalid escape in {input:?}")),
        }
    }
    Ok(out)
}

fn test_parser() -> impl Parser {
    let mut options = mimir_promql::promqlext::new_promql_parser_options();
    options.enable_unquoted_utf8_names = true;
    new_parser(options)
}

fn convert_histogram(histogram: mimir_promql::FloatHistogram) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: match histogram.counter_reset_hint {
            mimir_promql::parse::CounterResetHint::Unknown => {
                CounterResetHint::UnknownCounterReset
            }
            mimir_promql::parse::CounterResetHint::CounterReset => CounterResetHint::CounterReset,
            mimir_promql::parse::CounterResetHint::NotCounterReset => {
                CounterResetHint::NotCounterReset
            }
            mimir_promql::parse::CounterResetHint::GaugeType => CounterResetHint::GaugeType,
        },
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count,
        count: histogram.count,
        sum: histogram.sum,
        positive_spans: histogram
            .positive_spans
            .into_iter()
            .map(|span| HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: histogram
            .negative_spans
            .into_iter()
            .map(|span| HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: histogram.positive_buckets,
        negative_buckets: histogram.negative_buckets,
        custom_values: histogram.custom_values,
    }
}

fn parse_duration_ms(value: &str) -> Result<i64, String> {
    mimir_promql::parse::parse_duration_public(value).map(|ns| ns / 1_000_000)
}

fn run_commands(
    commands: &[Command],
    delayed_name_removal: bool,
    engine_factory: EngineFactory,
) -> Result<(), String> {
    let mut engine = engine_factory(delayed_name_removal)?;
    let mut storage = MemoryStorage::default();
    let mut failures = Vec::new();
    for command in commands {
        match command {
            Command::Clear => {
                storage = MemoryStorage::default();
                // Go drops the engine's caches when the test storage is closed.
                engine = engine_factory(delayed_name_removal)?;
            }
            Command::Load(block) => append_load_block(&mut storage, block)?,
            Command::Eval(eval) => {
                if let Err(error) = run_eval(&engine, &storage, eval) {
                    failures.push(error);
                }
            }
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n  "))
    }
}

fn run_eval(engine: &Engine, storage: &MemoryStorage, eval: &EvalCase) -> Result<(), String> {
    let storage: Arc<dyn Storage> = Arc::new(storage.clone());
    if let EvalKind::Instant { at_ms } = eval.kind {
        if let Some((start_ms, _, step_ms)) = eval.expectations.range_vector {
            let mut query = engine.new_instant_query(Arc::clone(&storage), &eval.expression, at_ms)?;
            let result = query.exec();
            query.close();
            if let Some(error) = result.error {
                return Err(error);
            }
            let Value::Matrix(matrix) = result.value else {
                return Err(format!("expected matrix result for range-vector eval, got {:?}", result.value));
            };
            return check_matrix_with_range(eval, &matrix, start_ms, step_ms);
        }
    }

    let result = match eval.kind {
        EvalKind::Instant { at_ms } => {
            match engine.new_instant_query(Arc::clone(&storage), &eval.expression, at_ms) {
                Ok(mut query) => {
                    let result = query.exec();
                    query.close();
                    result
                }
                Err(error) => QueryResult {
                    error: Some(error),
                    ..QueryResult::default()
                },
            }
        }
        EvalKind::Range {
            start_ms,
            end_ms,
            step_ms,
        } => {
            match engine.new_range_query(
                Arc::clone(&storage),
                &eval.expression,
                start_ms,
                end_ms,
                step_ms,
            ) {
                Ok(mut query) => {
                    let result = query.exec();
                    query.close();
                    result
                }
                Err(error) => QueryResult {
                    error: Some(error),
                    ..QueryResult::default()
                },
            }
        }
    };
    check_eval_result(eval, &result)?;
    if result.error.is_some() {
        return Ok(());
    }

    if let EvalKind::Instant { at_ms } = eval.kind {
        let context_functions = ["range()", "step()", "start()", "end()"];
        let skip_range_check = eval.expectations.expected_string.is_some()
            || eval.expectations.scalar.is_some()
            || eval.expectations.metrics.is_empty()
            || eval.expectations.range_vector.is_some()
            || eval.expectations.ordered
            || eval.mode == Mode::Ordered
            || context_functions
                .iter()
                .any(|function| eval.expression.contains(function));
        if !skip_range_check {
            let mut query = engine.new_range_query(
                storage,
                &eval.expression,
                at_ms - 60_000,
                at_ms + 60_000,
                60_000,
            )?;
            let range_result = query.exec();
            query.close();
            if let Some(error) = range_result.error {
                return Err(format!("range-mode verification failed: {error}"));
            }
            let Value::Matrix(matrix) = range_result.value else {
                return Err(format!(
                    "expected matrix in range-mode verification, got {:?}",
                    range_result.value
                ));
            };
            let mut vector = Vec::new();
            for series in matrix {
                for point in series.floats {
                    if point.t == at_ms {
                        vector.push(Sample {
                            metric: series.metric.clone(),
                            t: point.t,
                            f: point.f,
                            h: None,
                        });
                    }
                }
                for point in series.histograms {
                    if point.t == at_ms {
                        vector.push(Sample {
                            metric: series.metric.clone(),
                            t: point.t,
                            f: 0.0,
                            h: point.h,
                        });
                    }
                }
            }
            check_vector(eval, &vector)
                .map_err(|error| format!("range-mode verification: {error}"))?;
        }
    }
    Ok(())
}

fn check_eval_result(eval: &EvalCase, result: &QueryResult) -> Result<(), String> {
    let location = format!("{}:{}", eval.file.display(), eval.line);
    let expected = &eval.expectations;
    let expects_failure = eval.mode == Mode::Fail
        || expected.fail
        || expected.fail_match.is_some()
        || expected.fail_message.is_some()
        || expected.fail_regex.is_some();

    if let Some(error) = &result.error {
        if !expects_failure {
            return Err(format!(
                "{location}: query {expression:?} failed unexpectedly: {error}",
                expression = eval.expression
            ));
        }
        if let Some(message) = &expected.fail_message {
            if message != error {
                return Err(format!(
                    "{location}: expected error {message:?}, got {error:?}"
                ));
            }
        }
        if let Some(pattern) = &expected.fail_regex {
            if !pattern.is_match(error) {
                return Err(format!(
                    "{location}: expected error matching {pattern:?}, got {error:?}"
                ));
            }
        }
        if let Some(matcher) = &expected.fail_match {
            if !matcher.matches(error) {
                return Err(format!(
                    "{location}: expected error matching {matcher:?}, got {error:?}"
                ));
            }
        }
        return Ok(());
    }
    if expects_failure {
        return Err(format!(
            "{location}: query {expression:?} unexpectedly succeeded",
            expression = eval.expression
        ));
    }

    if eval.mode == Mode::Warn && result.warnings.is_empty() {
        return Err(format!("{location}: expected warnings, got none"));
    }
    if eval.mode == Mode::Info && result.infos.is_empty() {
        return Err(format!("{location}: expected info annotations, got none"));
    }
    check_annotations(&location, &expected.warn, &result.warnings, "warn")?;
    check_annotations(&location, &expected.info, &result.infos, "info")?;
    if expected.no_warn && !result.warnings.is_empty() {
        return Err(format!(
            "{location}: unexpected warnings: {:?}",
            result.warnings
        ));
    }
    if expected.no_info && !result.infos.is_empty() {
        return Err(format!("{location}: unexpected info annotations: {:?}", result.infos));
    }

    if let Some(expected_string) = &expected.expected_string {
        return match &result.value {
            Value::String(PromString { v, .. }) if v == expected_string => Ok(()),
            other => Err(format!(
                "{location}: expected string {expected_string:?}, got {other:?}"
            )),
        };
    }

    if let Some(expected_scalar) = expected.scalar {
        let actual = match &result.value {
            Value::Scalar(Scalar { v, .. }) => *v,
            Value::Vector(samples) if samples.len() == 1 && samples[0].h.is_none() => samples[0].f,
            other => {
                return Err(format!(
                    "{location}: expected scalar {expected_scalar}, got {other:?}"
                ))
            }
        };
        if !almost_equal(expected_scalar, actual) {
            return Err(format!(
                "{location}: expected scalar {expected_scalar}, got {actual}"
            ));
        }
        return Ok(());
    }

    match &result.value {
        Value::Vector(vector) => check_vector(eval, vector),
        Value::Matrix(matrix) => check_matrix(eval, matrix),
        Value::Scalar(Scalar { v, .. }) => Err(format!(
            "{location}: expected vector/matrix, got scalar {v}"
        )),
        Value::String(value) => Err(format!(
            "{location}: expected vector/matrix, got string {value:?}"
        )),
    }
}

fn check_annotations(
    location: &str,
    expected: &[ExpectCmd],
    actual: &[String],
    kind: &str,
) -> Result<(), String> {
    for expected_annotation in expected {
        if !actual.iter().any(|actual| expected_annotation.matches(actual)) {
            return Err(format!(
                "{location}: expected {kind} annotation matching {expected_annotation:?}, got {actual:?}"
            ));
        }
    }
    if expected.is_empty() {
        return Ok(());
    }
    for actual_annotation in actual {
        if !expected
            .iter()
            .any(|expected| expected.matches(actual_annotation))
        {
            return Err(format!(
                "{location}: unexpected {kind} annotation {actual_annotation:?}"
            ));
        }
    }
    Ok(())
}

fn check_vector(eval: &EvalCase, actual: &[Sample]) -> Result<(), String> {
    let location = format!("{}:{}", eval.file.display(), eval.line);
    let expected = &eval.expectations;
    if expected.range_vector.is_some() {
        return Err(format!(
            "{location}: expected range vector, got instant vector {actual:?}"
        ));
    }
    if expected.metrics.is_empty() {
        if actual.is_empty() {
            return Ok(());
        }
        return Err(format!(
            "{location}: expected no vector samples, got {actual:?}"
        ));
    }
    let mut seen = vec![false; expected.metrics.len()];
    for (actual_index, sample) in actual.iter().enumerate() {
        let Some(index) = expected
            .metrics
            .iter()
            .position(|series| series.metric == sample.metric)
        else {
            return Err(format!(
                "{location}: unexpected metric {} with value {:?}",
                sample.metric, sample.f
            ));
        };
        let expected_series = &expected.metrics[index];
        if expected.ordered && expected_series.position != actual_index {
            return Err(format!(
                "{location}: metric {} at position {}, expected position {}",
                sample.metric,
                actual_index + 1,
                expected_series.position + 1
            ));
        }
        seen[index] = true;
        let Some(value) = expected_series.values.first() else {
            return Err(format!(
                "{location}: expected no values for {}",
                sample.metric
            ));
        };
        match (value, &sample.h) {
            (ExpectedValue::Float(expected), None) => {
                if !almost_equal(*expected, sample.f) {
                    return Err(format!(
                        "{location}: expected {} for {}, got {}",
                        expected, sample.metric, sample.f
                    ));
                }
            }
            (ExpectedValue::Histogram(expected), Some(actual_histogram)) => {
                if !histograms_match(expected.histogram.as_ref(), actual_histogram, expected.counter_reset_hint_set) {
                    return Err(format!(
                        "{location}: histogram mismatch for {}: expected {:?}, got {:?}",
                        sample.metric, expected, actual_histogram
                    ));
                }
            }
            (ExpectedValue::Omitted, _) => {
                return Err(format!(
                    "{location}: expected omitted value for {}, got {:?}",
                    sample.metric, sample.f
                ))
            }
            (ExpectedValue::Float(expected), Some(_)) => {
                return Err(format!(
                    "{location}: expected float {expected} for {}, got histogram",
                    sample.metric
                ))
            }
            (ExpectedValue::Histogram(_), None) => {
                return Err(format!(
                    "{location}: expected histogram for {}, got float {}",
                    sample.metric, sample.f
                ))
            }
        }
    }
    for (index, expected_series) in expected.metrics.iter().enumerate() {
        if !seen[index] {
            return Err(format!(
                "{location}: expected metric {} not found",
                expected_series.metric
            ));
        }
    }
    Ok(())
}

fn check_matrix(eval: &EvalCase, actual: &[Series]) -> Result<(), String> {
    let (start_ms, step_ms) = match eval.kind {
        EvalKind::Range { start_ms, step_ms, .. } => (start_ms, step_ms),
        EvalKind::Instant { at_ms } => (at_ms, 0),
    };
    check_matrix_with_range(eval, actual, start_ms, step_ms)
}

fn check_matrix_with_range(
    eval: &EvalCase,
    actual: &[Series],
    start_ms: i64,
    step_ms: i64,
) -> Result<(), String> {
    let location = format!("{}:{}", eval.file.display(), eval.line);
    let expected = &eval.expectations;
    if actual.len() != expected.metrics.len() {
        return Err(format!(
            "{location}: expected {} series, got {}: {:?}",
            expected.metrics.len(),
            actual.len(),
            actual
        ));
    }
    for expected_series in &expected.metrics {
        let Some(actual_series) = actual
            .iter()
            .find(|series| series.metric == expected_series.metric)
        else {
            return Err(format!(
                "{location}: expected metric {} not found",
                expected_series.metric
            ));
        };
        let mut expected_floats = Vec::new();
        let mut expected_histograms: Vec<(HPoint, bool)> = Vec::new();
        for (index, value) in expected_series.values.iter().enumerate() {
            let t = start_ms + index as i64 * step_ms;
            match value {
                ExpectedValue::Omitted => {}
                ExpectedValue::Float(f) => expected_floats.push(FPoint::new(t, *f)),
                ExpectedValue::Histogram(h) => {
                    expected_histograms.push((HPoint::new(t, Some(Arc::clone(&h.histogram))), h.counter_reset_hint_set))
                }
            }
        }
        if expected_floats.len() != actual_series.floats.len()
            || expected_histograms.len() != actual_series.histograms.len()
        {
            return Err(format!(
                "{location}: expected {} float points and {} histogram points for {}, got {} and {}",
                expected_floats.len(),
                expected_histograms.len(),
                expected_series.metric,
                actual_series.floats.len(),
                actual_series.histograms.len()
            ));
        }
        for (expected_point, actual_point) in
            expected_floats.iter().zip(&actual_series.floats)
        {
            if expected_point.t != actual_point.t
                || !almost_equal(expected_point.f, actual_point.f)
            {
                return Err(format!(
                    "{location}: expected float {:?} for {}, got {:?}",
                    expected_point, expected_series.metric, actual_point
                ));
            }
        }
        for (expected_point, actual_point) in
            expected_histograms.iter().zip(&actual_series.histograms)
        {
            if expected_point.0.t != actual_point.t {
                return Err(format!(
                    "{location}: expected histogram at {} for {}, got {}",
                    expected_point.0.t, expected_series.metric, actual_point.t
                ));
            }
            match (&expected_point.0.h, &actual_point.h) {
                (Some(expected_histogram), Some(actual_histogram)) => {
                    if !histograms_match(expected_histogram, actual_histogram, expected_point.1) {
                        return Err(format!(
                            "{location}: histogram mismatch for {} at {}",
                            expected_series.metric, expected_point.0.t
                        ));
                    }
                }
                _ => {
                    return Err(format!(
                        "{location}: histogram presence mismatch for {} at {}",
                        expected_series.metric, expected_point.0.t
                    ))
                }
            }
        }
    }
    Ok(())
}

fn almost_equal(expected: f64, actual: f64) -> bool {
    if expected.is_nan() || actual.is_nan() {
        return expected.is_nan() && actual.is_nan();
    }
    if expected.is_infinite() || actual.is_infinite() {
        return expected == actual;
    }
    let diff = (expected - actual).abs();
    diff <= EPSILON * expected.abs().max(actual.abs()).max(1.0)
}

fn histograms_match(
    expected: &FloatHistogram,
    actual: &FloatHistogram,
    counter_reset_hint_set: bool,
) -> bool {
    let mut expected = expected.clone();
    let mut actual = actual.clone();
    expected.compact(0);
    actual.compact(0);
    if expected.schema != actual.schema
        || !almost_equal(expected.count, actual.count)
        || !almost_equal(expected.sum, actual.sum)
        || expected.zero_threshold != actual.zero_threshold
        || !almost_equal(expected.zero_count, actual.zero_count)
        || (counter_reset_hint_set && expected.counter_reset_hint != actual.counter_reset_hint)
    {
        return false;
    }
    if expected.custom_values != actual.custom_values {
        return false;
    }
    if expected.positive_spans != actual.positive_spans
        || expected.negative_spans != actual.negative_spans
        || !float_slices_match(&expected.positive_buckets, &actual.positive_buckets)
        || !float_slices_match(&expected.negative_buckets, &actual.negative_buckets)
    {
        return false;
    }
    assert_histograms_match(&expected, &actual);
    true
}

fn float_slices_match(expected: &[f64], actual: &[f64]) -> bool {
    expected.len() == actual.len()
        && expected
            .iter()
            .zip(actual)
            .all(|(expected, actual)| almost_equal(*expected, *actual))
}

fn append_load_block(storage: &mut MemoryStorage, block: &LoadBlock) -> Result<(), String> {
    let mut new_series = Vec::new();
    for line in &block.lines {
        let (labels, values) = parse_series_values(line)?;
        let mut samples = Vec::new();
        for (index, value) in values.into_iter().enumerate() {
            let t = index as i64 * block.interval_ms;
            match value {
                ExpectedValue::Omitted => {}
                ExpectedValue::Float(f) => samples.push(StorageSample::Float(FPoint::new(t, f))),
                ExpectedValue::Histogram(h) => samples.push(StorageSample::Histogram(HPoint::new(
                    t,
                    Some(Arc::clone(&h.histogram)),
                ))),
            }
        }
        new_series.push(Arc::new(MemorySeries::new(labels, samples))
            as Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>);
    }
    if block.with_nhcb {
        append_nhcb_series(&mut new_series)?;
    }

    for series in new_series {
        if let Some(existing) = storage
            .series
            .iter_mut()
            .find(|existing| existing.labels() == series.labels())
        {
            let mut merged = existing.samples().to_vec();
            merged.extend_from_slice(series.samples());
            merged.sort_by_key(|sample| sample.timestamp());
            let mut deduped: Vec<StorageSample> = Vec::with_capacity(merged.len());
            for sample in merged {
                if let Some(last) = deduped.last_mut() {
                    if last.timestamp() == sample.timestamp() {
                        *last = sample;
                        continue;
                    }
                }
                deduped.push(sample);
            }
            *existing = Arc::new(MemorySeries::new(series.labels().clone(), deduped))
                as Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>;
        } else {
            storage.series.push(series);
        }
    }
    Ok(())
}

fn append_nhcb_series(
    series: &mut Vec<Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>>,
) -> Result<(), String> {
    #[derive(Clone)]
    struct TempBucket {
        le: f64,
        count: f64,
    }
    #[derive(Clone, Default)]
    struct TempHistogram {
        buckets: Vec<TempBucket>,
        count: f64,
        sum: f64,
        has_count: bool,
    }
    impl TempHistogram {
        fn set_bucket(&mut self, le: f64, count: f64) {
            if let Some(existing) = self.buckets.iter_mut().find(|bucket| bucket.le == le) {
                existing.count = count;
                return;
            }
            let index = self
                .buckets
                .iter()
                .position(|bucket| bucket.le > le)
                .unwrap_or(self.buckets.len());
            self.buckets.insert(index, TempBucket { le, count });
        }
    }

    let mut histograms: BTreeMap<String, (Labels, BTreeMap<i64, TempHistogram>)> = BTreeMap::new();
    for series in series.iter() {
        let labels = series.labels();
        let name = labels.get("__name__");
        let (suffix, base) = split_classic_histogram_name(name);
        if suffix == ClassicSuffix::None {
            continue;
        }
        for sample in series.samples() {
            let StorageSample::Float(point) = sample else {
                continue;
            };
            let key = format!("{base}{{{}}}", format_labels_without_name_and_le(labels));
            let entry = histograms.entry(key).or_insert_with(|| {
                let mut builder = LabelsBuilder::new(labels.clone());
                builder.set("__name__", &base);
                builder.del(&["le"]);
                (builder.labels(), BTreeMap::new())
            });
            let histogram = entry.1.entry(point.t).or_default();
            match suffix {
                ClassicSuffix::Bucket => {
                    let le = labels.get("le");
                    if let Ok(le) = le.parse::<f64>() {
                        if !le.is_nan() {
                            histogram.set_bucket(le, point.f);
                        }
                    }
                }
                ClassicSuffix::Count => {
                    histogram.count = point.f;
                    histogram.has_count = true;
                }
                ClassicSuffix::Sum => histogram.sum = point.f,
                ClassicSuffix::None => {}
            }
        }
    }

    for (_, (labels, samples_by_timestamp)) in histograms {
        let mut samples = Vec::new();
        for (t, mut histogram) in samples_by_timestamp {
            if !histogram.has_count {
                if let Some(last) = histogram.buckets.last() {
                    histogram.count = last.count;
                } else {
                    continue;
                }
            }
            if histogram
                .buckets
                .last()
                .is_none_or(|bucket| bucket.le != f64::INFINITY)
            {
                histogram.buckets.push(TempBucket {
                    le: f64::INFINITY,
                    count: histogram.count,
                });
            }
            let mut custom_values = Vec::new();
            let mut counts = Vec::new();
            let mut previous = 0.0;
            for bucket in &histogram.buckets {
                counts.push(bucket.count - previous);
                previous = bucket.count;
                if bucket.le != f64::INFINITY {
                    custom_values.push(bucket.le);
                }
            }
            if previous != histogram.count {
                return Err("NHCB conversion count mismatch".to_string());
            }
            let mut float_histogram = FloatHistogram {
                counter_reset_hint: CounterResetHint::UnknownCounterReset,
                schema: -53,
                count: histogram.count,
                sum: histogram.sum,
                positive_spans: vec![HistogramSpan {
                    offset: 0,
                    length: counts.len() as u32,
                }],
                positive_buckets: counts,
                custom_values,
                ..FloatHistogram::default()
            };
            float_histogram.compact(0);
            float_histogram
                .validate()
                .map_err(|err| format!("invalid NHCB histogram: {err}"))?;
            samples.push(StorageSample::Histogram(HPoint::new(
                t,
                Some(Arc::new(float_histogram)),
            )));
        }
        if !samples.is_empty() {
            series.push(Arc::new(MemorySeries::new(labels, samples))
                as Arc<
                    dyn mimir_streamingpromql::operators::selectors::StorageSeries,
                >);
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ClassicSuffix {
    None,
    Bucket,
    Count,
    Sum,
}

fn split_classic_histogram_name(name: &str) -> (ClassicSuffix, String) {
    if let Some(base) = name.strip_suffix("_bucket") {
        (ClassicSuffix::Bucket, base.to_string())
    } else if let Some(base) = name.strip_suffix("_sum") {
        (ClassicSuffix::Sum, base.to_string())
    } else if let Some(base) = name.strip_suffix("_count") {
        (ClassicSuffix::Count, base.to_string())
    } else {
        (ClassicSuffix::None, name.to_string())
    }
}

fn format_labels_without_name_and_le(labels: &Labels) -> String {
    labels
        .iter()
        .filter(|(name, _)| *name != "__name__" && *name != "le")
        .map(|(name, value)| format!("{name}=\"{value}\""))
        .collect::<Vec<_>>()
        .join(",")
}
