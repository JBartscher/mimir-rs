//! Ported from github.com/prometheus/prometheus/promql/promqltest/test.go
//!
//! In-memory PromQL test-file runner for the vendored acceptance corpus.

#![allow(dead_code, unused_imports)]
#![allow(clippy::large_enum_variant)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock};

use mimir_promql::engine::storage::Sample;
use mimir_promql::engine::{
    Annotations, Engine, EngineError, EngineOpts, EvalSample, FPoint, Labels, Queryable, Scalar,
    StaticSeries, StorageSeries, StorageSeriesTrait, Value, Vector,
};
use mimir_promql::{Parser, SequenceValue};
use regex::Regex;

pub const EPSILON: f64 = 0.000001;
const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
static RANGE_VECTOR_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^expect range vector\s+from\s+(.+)\s+to\s+(.+)\s+step\s+(.+)$").unwrap()
});
const MIN_NORMAL: f64 = f64::from_bits(0x0010_0000_0000_0000);
const TEST_START_MS: i64 = 0;

#[derive(Clone, Debug)]
pub struct LoadedSeries {
    pub metric: Labels,
    pub samples: Vec<Sample>,
}

#[derive(Clone, Debug)]
pub enum Command {
    Clear,
    Load {
        with_nhcb: bool,
        series: Vec<LoadedSeries>,
    },
    Eval(EvalCommand),
}

#[derive(Clone, Debug)]
pub struct EvalCommand {
    pub expr: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
    pub is_range: bool,
    pub fail: bool,
    pub warn: bool,
    pub info: bool,
    pub ordered: bool,
    pub expected: Vec<ExpectedSeries>,
    pub expect_scalar: bool,
    pub expected_scalar: Option<SequenceValue>,
    pub expected_string: Option<String>,
    pub expected_fail_message: Option<String>,
    pub expected_fail_regexp: Option<String>,
    pub expected_annotations: ExpectedAnnotations,
    pub exclude_from_range_query: bool,
    pub line: usize,
}

impl EvalCommand {
    pub fn is_fail(&self) -> bool {
        self.fail || !self.expected_annotations.fail.is_empty()
    }
    pub fn is_ordered(&self) -> bool {
        self.ordered || !self.expected_annotations.ordered.is_empty()
    }
    pub fn eval_ms(&self) -> i64 {
        self.end_ms
    }
}

#[derive(Clone, Debug)]
pub struct ExpectedSeries {
    pub metric: Labels,
    pub vals: Vec<SequenceValue>,
    pub pos: usize,
}

#[derive(Clone, Debug, Default)]
pub struct ExpectedAnnotations {
    pub ordered: Vec<ExpectMatch>,
    pub fail: Vec<ExpectMatch>,
    pub warn: Vec<ExpectMatch>,
    pub no_warn: bool,
    pub info: Vec<ExpectMatch>,
    pub no_info: bool,
}

#[derive(Clone, Debug)]
pub struct ExpectMatch {
    pub regex: Option<Regex>,
    pub message: Option<String>,
}

impl ExpectMatch {
    fn any() -> Self {
        Self {
            regex: Some(Regex::new("^.*$").unwrap()),
            message: None,
        }
    }
    fn matches(&self, s: &str) -> bool {
        if let Some(re) = &self.regex {
            re.is_match(s)
        } else if let Some(msg) = &self.message {
            msg == s
        } else {
            true
        }
    }
}

pub fn parser_options() -> mimir_promql::Options {
    mimir_promql::Options {
        enable_experimental_functions: true,
        enable_binop_fill_modifiers: true,
        enable_unquoted_utf8_names: true,
        functions: None,
    }
}

pub fn test_engine() -> Engine {
    Engine::new(EngineOpts {
        max_samples: 10_000,
        enable_at_modifier: true,
        enable_negative_offset: true,
        enable_delayed_name_removal: true,
        enable_experimental_functions: true,
        enable_binop_fill_modifiers: true,
        enable_unquoted_utf8_names: true,
        use_start_timestamps: true,
        no_step_subquery_interval_fn: Arc::new(|_| 60_000),
        ..EngineOpts::default()
    })
}

fn strip_comments(input: &str) -> Vec<String> {
    input
        .lines()
        .map(|l| {
            let t = l.trim();
            if t.starts_with('#') {
                String::new()
            } else {
                t.to_string()
            }
        })
        .collect()
}

fn parse_duration_ns(s: &str) -> Result<i64, String> {
    if s == "0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err("empty duration string".to_string());
    }
    let orig = s;
    let mut rest = s;
    let mut dur = 0u64;
    let mut last_unit_pos = 0u8;
    while !rest.is_empty() {
        let bytes = rest.as_bytes();
        if !bytes[0].is_ascii_digit() {
            return Err(format!("not a valid duration string: {orig:?}"));
        }
        let mut i = 0;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        let v: u64 = rest[..i]
            .parse()
            .map_err(|_| format!("not a valid duration string: {orig:?}"))?;
        rest = &rest[i..];
        let bytes = rest.as_bytes();
        let mut j = 0;
        while j < bytes.len() && !bytes[j].is_ascii_digit() {
            j += 1;
        }
        if j == 0 {
            return Err(format!("not a valid duration string: {orig:?}"));
        }
        let unit = &rest[..j];
        rest = &rest[j..];
        let (pos, mult) = match unit {
            "y" => (1, 1000u64 * 60 * 60 * 24 * 365),
            "w" => (2, 1000u64 * 60 * 60 * 24 * 7),
            "d" => (3, 1000u64 * 60 * 60 * 24),
            "h" => (4, 1000u64 * 60 * 60),
            "m" => (5, 1000u64 * 60),
            "s" => (6, 1000u64),
            "ms" => (7, 1u64),
            _ => return Err(format!("unknown unit {unit:?} in duration {orig:?}")),
        };
        if pos <= last_unit_pos {
            return Err(format!("not a valid duration string: {orig:?}"));
        }
        last_unit_pos = pos;
        if v > (1u64 << 63) / mult {
            return Err("duration out of range".to_string());
        }
        dur += v * mult;
        if dur > (1u64 << 63) - 1 {
            return Err("duration out of range".to_string());
        }
    }
    Ok((dur as i64).saturating_mul(1_000_000))
}

fn duration_ms(s: &str) -> Result<i64, String> {
    if let Ok(v) = s.parse::<i64>() {
        return Ok(v * 1000);
    }
    Ok(parse_duration_ns(s)? / 1_000_000)
}

fn parse_series_line(line: &str) -> Result<(Labels, Vec<SequenceValue>), String> {
    let parser = mimir_promql::new_parser(parser_options());
    let (metric, vals, err) = parser.parse_series_desc(line);
    if let Err(e) = err {
        return Err(e.error_string());
    }
    let metric = metric.unwrap_or_default();
    Ok((metric, vals.unwrap_or_default()))
}
fn is_st_line(line: &str) -> bool {
    let line = line.trim();
    line.find([' ', '\t'])
        .is_some_and(|idx| line[..idx].ends_with("@st"))
}

fn parse_duration_prefix(s: &str) -> Result<(i64, String), String> {
    if s.is_empty() {
        return Err("empty duration".to_string());
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let negative = match bytes[0] {
        b'-' => {
            i += 1;
            true
        }
        b'+' => {
            i += 1;
            false
        }
        _ => false,
    };
    let start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == start {
        return Err(format!("expected digits in duration {s:?}"));
    }
    while i < bytes.len() && bytes[i].is_ascii_alphabetic() && bytes[i] != b'x' {
        i += 1;
    }
    let dur = parse_duration_ns(&s[start..i])
        .map_err(|e| format!("invalid duration {:?}: {e}", &s[start..i]))?;
    let ms = dur / 1_000_000;
    Ok((if negative { -ms } else { ms }, s[i..].to_string()))
}

fn parse_st_item(item: &str) -> Result<Vec<SequenceValue>, String> {
    fn omitted(n: usize) -> Vec<SequenceValue> {
        vec![
            SequenceValue {
                value: 0.0,
                omitted: true,
                histogram: None,
                counter_reset_hint_set: false,
            };
            n
        ]
    }
    fn value(v: f64) -> SequenceValue {
        SequenceValue {
            value: v,
            omitted: false,
            histogram: None,
            counter_reset_hint_set: false,
        }
    }
    if item == "_" {
        return Ok(omitted(1));
    }
    if let Some(count) = item.strip_prefix("_x") {
        let n = count
            .parse::<u64>()
            .map_err(|_| "invalid repeat count".to_string())?;
        if n == 0 {
            return Err("invalid repeat count".to_string());
        }
        return Ok(omitted(n as usize));
    }
    let (base, rest) = parse_duration_prefix(item)?;
    if rest.is_empty() {
        return Ok(vec![value(base as f64)]);
    }
    if let Some(count) = rest.strip_prefix('x') {
        let n = count
            .parse::<u64>()
            .map_err(|_| "invalid repeat count".to_string())?;
        return Ok(vec![value(base as f64); n as usize + 1]);
    }
    let negative = match rest.as_bytes()[0] {
        b'+' => false,
        b'-' => true,
        other => {
            return Err(format!(
                "unexpected character {:?} after duration",
                other as char
            ))
        }
    };
    let (mut delta, rest2) = parse_duration_prefix(&rest[1..])?;
    if negative {
        delta = -delta;
    }
    let count = rest2
        .strip_prefix('x')
        .ok_or_else(|| "expected 'x<count>' after step duration".to_string())?;
    let n = count
        .parse::<u64>()
        .map_err(|_| "invalid repeat count".to_string())?;
    let mut out = Vec::with_capacity(n as usize + 1);
    let mut offset = base;
    for _ in 0..=n {
        out.push(value(offset as f64));
        offset += delta;
    }
    Ok(out)
}

fn parse_st_line(line: &str) -> Result<(Labels, Vec<SequenceValue>), String> {
    let line = line.trim();
    let space = line
        .find([' ', '\t'])
        .ok_or_else(|| "invalid @st line: missing value sequence".to_string())?;
    let metric_part = line[..space].trim_end_matches("@st");
    let vals_part = line[space + 1..].trim();
    let (metric, _vals) = parse_series_line(&format!("{metric_part} _"))?;
    let mut st_vals = Vec::new();
    for item in vals_part.split_whitespace() {
        st_vals.extend(parse_st_item(item)?);
    }
    Ok((metric, st_vals))
}

pub fn parser_hist_to_tsdb(
    h: &mimir_promql::parse::FloatHistogram,
) -> mimir_tsdb::chunkenc::FloatHistogram {
    use mimir_promql::parse::CounterResetHint as PHint;
    mimir_tsdb::chunkenc::FloatHistogram {
        counter_reset_hint: match h.counter_reset_hint {
            PHint::Unknown => mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
            PHint::CounterReset => mimir_tsdb::chunkenc::CounterResetHint::CounterReset,
            PHint::NotCounterReset => mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset,
            PHint::GaugeType => mimir_tsdb::chunkenc::CounterResetHint::GaugeType,
        },
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| mimir_tsdb::chunkenc::HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| mimir_tsdb::chunkenc::HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

pub fn parse_commands(input: &str) -> Result<Vec<Command>, String> {
    let lines = strip_comments(input);
    let mut cmds = Vec::new();
    let mut i = 0usize;
    let load_re = Regex::new(r"^load(?:_(with_nhcb))?\s+(.+?)$").unwrap();
    let instant_re =
        Regex::new(r"^eval(?:_(fail|warn|ordered|info))?\s+instant\s+(?:at\s+(.+?))?\s+(.+)$")
            .unwrap();
    let range_re = Regex::new(
        r"^eval(?:_(fail|warn|info))?\s+range\s+from\s+(.+)\s+to\s+(.+)\s+step\s+(.+?)\s+(.+)$",
    )
    .unwrap();
    while i < lines.len() {
        let line = &lines[i];
        if line.is_empty() {
            i += 1;
            continue;
        }
        let first = line
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
        if first == "clear" {
            cmds.push(Command::Clear);
            i += 1;
            continue;
        }
        if first.starts_with("load") {
            let caps = load_re
                .captures(line)
                .ok_or_else(|| format!("invalid load line {line}"))?;
            let with_nhcb = caps.get(1).is_some();
            let step = duration_ms(caps.get(2).unwrap().as_str())?;
            let mut series = Vec::new();
            let mut j = i + 1;
            let mut pending_st: Option<Vec<SequenceValue>> = None;
            let mut pending_metric: Option<Labels> = None;
            let mut pending_line = 0usize;
            while j < lines.len() && !lines[j].is_empty() {
                if is_st_line(&lines[j]) {
                    if pending_st.is_some() {
                        return Err(format!(
                            "line {}: @st line has no following sample line",
                            pending_line + 1
                        ));
                    }
                    let (metric, vals) = parse_st_line(&lines[j])?;
                    pending_st = Some(vals);
                    pending_metric = Some(metric);
                    pending_line = j;
                    j += 1;
                    continue;
                }
                let (metric, vals) = parse_series_line(&lines[j])?;
                let mut st_vals = None;
                if let Some(st) = pending_st.take() {
                    if pending_metric.as_ref() != Some(&metric) {
                        return Err(format!(
                            "line {}: @st metric does not match the following sample line metric",
                            pending_line + 1
                        ));
                    }
                    if st.len() != vals.len() {
                        return Err(format!(
                            "line {}: @st line has {} values but sample line has {}",
                            pending_line + 1,
                            st.len(),
                            vals.len()
                        ));
                    }
                    st_vals = Some(st);
                }
                let mut samples = Vec::new();
                let mut ts = TEST_START_MS;
                for (idx, v) in vals.iter().enumerate() {
                    if !v.omitted {
                        let mut st = 0i64;
                        if let Some(st_vals) = &st_vals {
                            if !st_vals[idx].omitted {
                                st = ts + st_vals[idx].value as i64;
                            }
                        }
                        if let Some(h) = &v.histogram {
                            samples.push(Sample {
                                t: ts,
                                st,
                                f: 0.0,
                                h: None,
                                fh: Some(parser_hist_to_tsdb(h)),
                            });
                        } else {
                            samples.push(Sample {
                                t: ts,
                                st,
                                f: v.value,
                                h: None,
                                fh: None,
                            });
                        }
                    }
                    ts += step;
                }
                normalize_loaded_histogram_hints(&mut samples);
                series.push(LoadedSeries { metric, samples });
                j += 1;
            }
            if pending_st.is_some() {
                return Err(format!(
                    "line {}: @st line has no following sample line",
                    pending_line + 1
                ));
            }
            cmds.push(Command::Load { with_nhcb, series });
            i = j;
            continue;
        }
        if first.starts_with("eval") {
            let (next, cmd) = parse_eval(&lines, i, &instant_re, &range_re)?;
            cmds.push(Command::Eval(cmd));
            i = next;
            continue;
        }
        return Err(format!("invalid command line {}: {line}", i + 1));
    }
    Ok(cmds)
}

fn parse_eval(
    lines: &[String],
    i: usize,
    instant_re: &Regex,
    range_re: &Regex,
) -> Result<(usize, EvalCommand), String> {
    let line = &lines[i];
    let (is_range, caps) = if let Some(c) = range_re.captures(line) {
        (true, c)
    } else if let Some(c) = instant_re.captures(line) {
        (false, c)
    } else {
        return Err(format!("invalid eval command line {}: {line}", i + 1));
    };
    let mode = caps.get(1).map(|m| m.as_str()).unwrap_or("");
    let mut cmd = EvalCommand {
        expr: String::new(),
        start_ms: 0,
        end_ms: 0,
        step_ms: 0,
        is_range,
        fail: mode == "fail",
        warn: mode == "warn",
        info: mode == "info",
        ordered: mode == "ordered",
        expected: Vec::new(),
        expect_scalar: false,
        expected_scalar: None,
        expected_string: None,
        expected_fail_message: None,
        expected_fail_regexp: None,
        expected_annotations: ExpectedAnnotations::default(),
        exclude_from_range_query: false,
        line: i + 1,
    };
    if is_range {
        cmd.start_ms = duration_ms(caps.get(2).unwrap().as_str())?;
        cmd.end_ms = duration_ms(caps.get(3).unwrap().as_str())?;
        cmd.step_ms = duration_ms(caps.get(4).unwrap().as_str())?;
        cmd.expr = caps.get(5).unwrap().as_str().to_string();
    } else {
        let at = caps.get(2).map(|m| m.as_str()).unwrap_or("0s");
        cmd.start_ms = duration_ms(at)?;
        cmd.end_ms = cmd.start_ms;
        cmd.expr = caps.get(3).unwrap().as_str().to_string();
    }
    let parser = mimir_promql::new_parser(parser_options());
    let (_, err) = parser.parse_expr(&cmd.expr);
    if let Err(e) = err {
        return Err(e.error_string());
    }
    let mut j = i + 1;
    let mut pos = 0usize;
    while j < lines.len() && !lines[j].is_empty() {
        let def = &lines[j];
        if cmd.fail && def.starts_with("expected_fail_message") {
            cmd.expected_fail_message = Some(
                def.trim_start_matches("expected_fail_message")
                    .trim()
                    .to_string(),
            );
            j += 1;
            break;
        }
        if cmd.fail && def.starts_with("expected_fail_regexp") {
            cmd.expected_fail_regexp = Some(
                def.trim_start_matches("expected_fail_regexp")
                    .trim()
                    .to_string(),
            );
            j += 1;
            break;
        }
        if def.starts_with("expect range vector") {
            let c = RANGE_VECTOR_RE
                .captures(def)
                .ok_or_else(|| format!("bad range vector {def}"))?;
            cmd.start_ms = duration_ms(c.get(1).unwrap().as_str())?;
            cmd.end_ms = duration_ms(c.get(2).unwrap().as_str())?;
            cmd.step_ms = duration_ms(c.get(3).unwrap().as_str())?;
            cmd.exclude_from_range_query = true;
            j += 1;
            continue;
        }
        if def.starts_with("expect string") {
            cmd.expected_string = Some(parse_as_string_literal(def)?);
            cmd.exclude_from_range_query = true;
            j += 1;
            continue;
        }
        if def.split(' ').next() == Some("expect") {
            let (kind, matcher) = parse_expect_match(def)?;
            match kind {
                "ordered" => cmd.expected_annotations.ordered.push(matcher),
                "fail" => cmd.expected_annotations.fail.push(matcher),
                "warn" => cmd.expected_annotations.warn.push(matcher),
                "no_warn" => cmd.expected_annotations.no_warn = true,
                "info" => cmd.expected_annotations.info.push(matcher),
                "no_info" => cmd.expected_annotations.no_info = true,
                _ => {}
            }
            j += 1;
            continue;
        }
        if let Ok(v) = parse_number(def) {
            cmd.expect_scalar = true;
            cmd.expected_scalar = Some(SequenceValue {
                value: v,
                omitted: false,
                histogram: None,
                counter_reset_hint_set: false,
            });
            j += 1;
            break;
        }
        let (metric, vals) = parse_series_line(def)?;
        pos += 1;
        cmd.expected.push(ExpectedSeries { metric, vals, pos });
        j += 1;
    }
    Ok((j, cmd))
}

fn parse_as_string_literal(line: &str) -> Result<String, String> {
    let s = line
        .strip_prefix("expect string")
        .ok_or_else(|| "invalid expect string".to_string())?
        .trim();
    if s.is_empty() {
        return Err(
            "expected string literal not valid - a quoted string literal is required".to_string(),
        );
    }
    let raw_quote = char::from(96u8);
    if s.starts_with(raw_quote) && s.ends_with(raw_quote) {
        return Ok(s[1..s.len() - 1].to_string());
    }
    serde_json::from_str::<String>(s).map_err(|_| {
        "expected string literal not valid - check that the string is correctly quoted".to_string()
    })
}

fn parse_expect_match(def: &str) -> Result<(&str, ExpectMatch), String> {
    let re =
        Regex::new(r"^expect\s+(ordered|fail|warn|no_warn|info|no_info)(?:\s+(regex|msg):(.+))?$")
            .unwrap();
    let caps = re
        .captures(def)
        .ok_or_else(|| "invalid expect statement".to_string())?;
    let kind = caps.get(1).unwrap().as_str();
    let matcher = match caps.get(2).map(|m| m.as_str()) {
        None => ExpectMatch::any(),
        Some("msg") => ExpectMatch {
            regex: None,
            message: Some(caps.get(3).unwrap().as_str().trim().to_string()),
        },
        Some("regex") => {
            let pattern = caps.get(3).unwrap().as_str().trim();
            let re = Regex::new(pattern)
                .map_err(|e| format!("invalid regex {pattern} for expect: {e}"))?;
            ExpectMatch {
                regex: Some(re),
                message: None,
            }
        }
        Some(other) => return Err(format!("invalid token {other} after expect")),
    };
    Ok((kind, matcher))
}

fn parse_number(s: &str) -> Result<f64, String> {
    match s {
        "+Inf" | "Inf" => Ok(f64::INFINITY),
        "-Inf" => Ok(f64::NEG_INFINITY),
        "NaN" => Ok(f64::NAN),
        _ => s.parse::<f64>().map_err(|_| "not number".to_string()),
    }
}

fn normalize_loaded_histogram_hints(samples: &mut [Sample]) {
    #[derive(Clone, Copy, PartialEq)]
    enum ChunkKind {
        Counter,
        Gauge,
    }

    let mut kind: Option<ChunkKind> = None;
    let mut first_in_chunk = true;
    let mut prev: Option<mimir_tsdb::chunkenc::FloatHistogram> = None;
    for sample in samples {
        let Some(h) = sample.fh.as_mut() else {
            kind = None;
            prev = None;
            continue;
        };
        let source_hint = h.counter_reset_hint;
        let mut new_chunk = false;
        match source_hint {
            mimir_tsdb::chunkenc::CounterResetHint::GaugeType => {
                if kind != Some(ChunkKind::Gauge) {
                    new_chunk = true;
                }
                kind = Some(ChunkKind::Gauge);
            }
            mimir_tsdb::chunkenc::CounterResetHint::CounterReset => {
                new_chunk = true;
                kind = Some(ChunkKind::Counter);
            }
            _ => match kind {
                None | Some(ChunkKind::Gauge) => {
                    new_chunk = true;
                    kind = Some(ChunkKind::Counter);
                }
                Some(ChunkKind::Counter) => {
                    if let Some(previous) = &prev {
                        let layout_change = h.schema != previous.schema
                            || h.zero_threshold != previous.zero_threshold
                            || (h.uses_custom_buckets()
                                && !mimir_tsdb::chunkenc::histogram_model::custom_bucket_bounds_match(
                                    &h.custom_values,
                                    &previous.custom_values,
                                ));
                        let mut probe = h.clone();
                        probe.counter_reset_hint =
                            mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset;
                        new_chunk = layout_change || probe.detect_reset(previous);
                    }
                }
            },
        }
        if new_chunk {
            first_in_chunk = true;
        }
        h.counter_reset_hint = if kind == Some(ChunkKind::Gauge) {
            mimir_tsdb::chunkenc::CounterResetHint::GaugeType
        } else if first_in_chunk {
            mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset
        } else {
            mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset
        };
        first_in_chunk = false;
        prev = Some(h.clone());
    }
}

pub fn build_queryable(series: &[LoadedSeries]) -> Arc<dyn Queryable> {
    let mut out: Vec<Box<dyn StorageSeriesTrait>> = Vec::new();
    for s in series {
        out.push(Box::new(StorageSeries::new(
            s.metric.clone(),
            s.samples.clone(),
        )));
    }
    Arc::new(StaticSeries::new(out))
}

mod compare;
mod eval;
mod histogram;

pub use eval::{run_file, run_file_with_engine};
pub use histogram::{append_custom_histograms, check_no_duplicate_series, merge_loaded_series};
