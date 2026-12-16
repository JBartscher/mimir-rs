//! Ported from net/http Request.ParseForm / FormValue and net/url ParseQuery, plus the
//! parameter parsers of github.com/prometheus/prometheus/web/api/v1/api.go
//! (parseTime, parseTimeParam, parseDuration, parseLimitParam, parseMatchersParam).

use std::time::Duration;

use axum::http::{HeaderMap, Method};
use mimir_promql::parse::Parser;
use mimir_tsdb::matcher::LabelMatcher;

/// Request form values in Go r.Form order: url-encoded body values first, then query values.
#[derive(Clone, Debug, Default)]
pub(crate) struct Form {
    pub(crate) pairs: Vec<(String, String)>,
    pub(crate) error: Option<String>,
}

impl Form {
    pub(crate) fn parse(
        method: &Method,
        headers: &HeaderMap,
        query: Option<&str>,
        body: &[u8],
    ) -> Self {
        let mut error = None;
        let mut post = Vec::new();
        if *method == Method::POST || *method == Method::PUT || *method == Method::PATCH {
            let content_type = headers
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let media_type = content_type
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            if media_type == "application/x-www-form-urlencoded" {
                let (pairs, err) = parse_query(&String::from_utf8_lossy(body));
                post = pairs;
                error = err;
            }
        }
        let (query_pairs, query_err) = parse_query(query.unwrap_or(""));
        if error.is_none() {
            error = query_err;
        }
        let mut pairs: Vec<(String, String)> = Vec::with_capacity(post.len() + query_pairs.len());
        let mut keys: Vec<&str> = Vec::new();
        for (key, _) in post.iter().chain(query_pairs.iter()) {
            if !keys.contains(&key.as_str()) {
                keys.push(key);
            }
        }
        for key in keys {
            for (k, v) in post.iter().chain(query_pairs.iter()) {
                if k == key {
                    pairs.push((k.clone(), v.clone()));
                }
            }
        }
        Self { pairs, error }
    }

    /// Go r.FormValue: the first value, or "" when absent.
    pub(crate) fn get(&self, key: &str) -> &str {
        self.pairs
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    }

    pub(crate) fn has(&self, key: &str) -> bool {
        self.pairs.iter().any(|(k, _)| k == key)
    }

    pub(crate) fn all(&self, key: &str) -> Vec<String> {
        self.pairs
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .collect()
    }
}

/// net/url ParseQuery: pairs that fail to decode are skipped and the first error is returned.
pub(crate) fn parse_query(raw: &str) -> (Vec<(String, String)>, Option<String>) {
    let mut out = Vec::new();
    let mut first_err = None;
    for segment in raw.split('&') {
        if segment.is_empty() {
            continue;
        }
        if segment.contains(';') {
            first_err.get_or_insert_with(|| "invalid semicolon separator in query".to_string());
            continue;
        }
        let (key, value) = segment.split_once('=').unwrap_or((segment, ""));
        let key = match query_unescape(key) {
            Ok(key) => key,
            Err(err) => {
                first_err.get_or_insert(err);
                continue;
            }
        };
        let value = match query_unescape(value) {
            Ok(value) => value,
            Err(err) => {
                first_err.get_or_insert(err);
                continue;
            }
        };
        out.push((key, value));
    }
    (out, first_err)
}

/// net/url QueryUnescape.
pub(crate) fn query_unescape(s: &str) -> Result<String, String> {
    unescape(s, true)
}

/// net/url PathUnescape.
pub(crate) fn path_unescape(s: &str) -> Result<String, String> {
    unescape(s, false)
}

fn unescape(s: &str, plus_is_space: bool) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        match bytes[idx] {
            b'%' => {
                let hex = |b: u8| (b as char).to_digit(16);
                match (
                    bytes.get(idx + 1).copied().and_then(hex),
                    bytes.get(idx + 2).copied().and_then(hex),
                ) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi * 16 + lo) as u8);
                        idx += 3;
                    }
                    _ => {
                        let end = (idx + 3).min(bytes.len());
                        return Err(format!(
                            "invalid URL escape {:?}",
                            String::from_utf8_lossy(&bytes[idx..end])
                        ));
                    }
                }
            }
            b'+' if plus_is_space => {
                out.push(b' ');
                idx += 1;
            }
            b => {
                out.push(b);
                idx += 1;
            }
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// FromTime(MinTime) of the Prometheus API.
pub(crate) const MIN_TIME_MS: i64 = -9_223_309_901_257_974_000;
/// FromTime(MaxTime) of the Prometheus API.
pub(crate) const MAX_TIME_MS: i64 = 9_223_309_901_257_974_999;
const MIN_TIME_FORMATTED: &str = "-292273086-05-16T16:47:06Z";
const MAX_TIME_FORMATTED: &str = "292277025-08-18T07:12:54.999999999Z";

/// parseTime, returned as timestamp.FromTime milliseconds.
pub(crate) fn parse_time(s: &str) -> Result<i64, String> {
    if let Some(t) = go_parse_float(s) {
        let fraction = (t.fract() * 1000.0).round() / 1000.0;
        let mut seconds = t.trunc() as i64;
        let mut nanos = (fraction * 1e9) as i64;
        if nanos < 0 {
            seconds -= 1;
            nanos += 1_000_000_000;
        } else if nanos >= 1_000_000_000 {
            seconds += 1;
            nanos -= 1_000_000_000;
        }
        return Ok(seconds.wrapping_mul(1000).wrapping_add(nanos / 1_000_000));
    }
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
        if s.contains('T') && !s.contains(' ') {
            return Ok(t.timestamp_millis());
        }
    }
    match s {
        MIN_TIME_FORMATTED => Ok(MIN_TIME_MS),
        MAX_TIME_FORMATTED => Ok(MAX_TIME_MS),
        _ => Err(format!("cannot parse {} to a valid timestamp", go_quote(s))),
    }
}

/// parseTimeParam: "" yields the default, failures are wrapped with the parameter name.
pub(crate) fn parse_time_param(form: &Form, name: &str, default: i64) -> Result<i64, String> {
    let value = form.get(name);
    if value.is_empty() {
        return Ok(default);
    }
    parse_time(value).map_err(|err| format!("invalid time value for '{name}': {err}"))
}

/// parseDuration, returned as a nanosecond count.
pub(crate) fn parse_duration(s: &str) -> Result<i64, String> {
    if let Some(d) = go_parse_float(s) {
        let ts = d * 1e9;
        if ts.is_nan() || ts >= 9_223_372_036_854_775_808.0 || ts < -9_223_372_036_854_775_808.0 {
            return Err(format!(
                "cannot parse {} to a valid duration. It overflows int64",
                go_quote(s)
            ));
        }
        return Ok(ts as i64);
    }
    if let Some(ms) = model_parse_duration(s) {
        return Ok(ms.saturating_mul(1_000_000));
    }
    Err(format!("cannot parse {} to a valid duration", go_quote(s)))
}

/// Prometheus model.ParseDuration, in milliseconds.
pub(crate) fn model_parse_duration(s: &str) -> Option<i64> {
    if s == "0" {
        return Some(0);
    }
    if s.is_empty() {
        return None;
    }
    const UNITS: [(&str, i64); 7] = [
        ("y", 365 * 24 * 3600 * 1000),
        ("w", 7 * 24 * 3600 * 1000),
        ("d", 24 * 3600 * 1000),
        ("h", 3600 * 1000),
        ("m", 60 * 1000),
        ("s", 1000),
        ("ms", 1),
    ];
    let bytes = s.as_bytes();
    let mut idx = 0;
    let mut next_unit = 0;
    let mut total: i64 = 0;
    while idx < bytes.len() {
        let start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx == start {
            return None;
        }
        let number: i64 = s[start..idx].parse().ok()?;
        let unit_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_alphabetic() {
            idx += 1;
        }
        let unit = &s[unit_start..idx];
        let pos = UNITS[next_unit..].iter().position(|(u, _)| *u == unit)?;
        let (_, mult) = UNITS[next_unit + pos];
        next_unit += pos + 1;
        total = total.checked_add(number.checked_mul(mult)?)?;
    }
    Some(total)
}

/// Go strconv.ParseFloat(s, 64) acceptance (Rust rejects "0x" forms and accepts no
/// "+Inf"/"Infinity" spellings differently; normalise those).
pub(crate) fn go_parse_float(s: &str) -> Option<f64> {
    if s.is_empty() || s.contains('_') {
        return None;
    }
    let lower = s.to_ascii_lowercase();
    let unsigned = lower.trim_start_matches(['+', '-']);
    if lower.len() - unsigned.len() > 1 {
        return None;
    }
    match unsigned {
        "inf" | "infinity" => {
            return Some(if lower.starts_with('-') {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            })
        }
        "nan" => return Some(f64::NAN),
        _ => {}
    }
    if unsigned.starts_with("0x") {
        return None;
    }
    if !unsigned
        .bytes()
        .all(|b| b.is_ascii_digit() || b == b'.' || b == b'e' || b == b'+' || b == b'-')
    {
        return None;
    }
    s.parse::<f64>().ok()
}

/// parseLimitParam (strconv.Atoi semantics).
pub(crate) fn parse_limit(s: &str) -> Result<usize, String> {
    if s.is_empty() {
        return Ok(0);
    }
    let limit = go_atoi(s)?;
    if limit < 0 {
        return Err("limit must be non-negative".to_string());
    }
    Ok(limit as usize)
}

/// strconv.Atoi with its error text.
pub(crate) fn go_atoi(s: &str) -> Result<i64, String> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "strconv.Atoi: parsing {}: invalid syntax",
            go_quote(s)
        ));
    }
    s.parse::<i64>()
        .map_err(|_| format!("strconv.Atoi: parsing {}: value out of range", go_quote(s)))
}

/// strconv.ParseBool with its error text.
pub(crate) fn go_parse_bool(s: &str) -> Result<bool, String> {
    match s {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err(format!(
            "strconv.ParseBool: parsing {}: invalid syntax",
            go_quote(s)
        )),
    }
}

/// Go %q for the ASCII-printable inputs we echo back.
pub(crate) fn go_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\u{b}' => out.push_str("\\v"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32))
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

pub(crate) fn promql_parser() -> mimir_promql::parse::PromQLParser {
    let mut options = mimir_promql::promqlext::new_promql_parser_options();
    options.functions = Some(mimir_promql::promqlext::extend_promql());
    mimir_promql::parse::new_parser(options)
}

/// ParseMetricSelectors via the Mimir parser.
pub(crate) fn parse_metric_selectors(raw: &[String]) -> Result<Vec<Vec<LabelMatcher>>, String> {
    let parser = promql_parser();
    let mut out = Vec::with_capacity(raw.len());
    for selector in raw {
        let (matchers, result) = parser.parse_metric_selector(selector);
        result.map_err(|err| err.to_string())?;
        out.push(matchers.unwrap_or_default());
    }
    Ok(out)
}

/// parseMatchersParam: every set needs one matcher that does not match the empty string.
pub(crate) fn parse_matchers_param(raw: &[String]) -> Result<Vec<Vec<LabelMatcher>>, String> {
    let sets = parse_metric_selectors(raw)?;
    for set in &sets {
        if !set.iter().any(|m| !m.matches("")) {
            return Err("match[] must contain at least one non-empty matcher".to_string());
        }
    }
    Ok(sets)
}

/// toHintLimit.
pub(crate) fn to_hint_limit(limit: usize) -> usize {
    if limit > 0 && limit < i64::MAX as usize {
        limit + 1
    } else {
        limit
    }
}

/// time.Duration.String for a nanosecond count.
pub(crate) fn go_duration_string(ns: i64) -> String {
    if ns < 0 {
        return format!(
            "-{}",
            mimir_querier::api::format_go_duration(Duration::from_nanos(ns.unsigned_abs()))
        );
    }
    mimir_querier::api::format_go_duration(Duration::from_nanos(ns as u64))
}
