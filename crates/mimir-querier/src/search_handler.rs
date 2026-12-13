//! Ported from github.com/grafana/mimir/pkg/querier/search_handler.go

use std::collections::BTreeMap;

use mimir_promql::parse::parse_metric_selector;
use mimir_tsdb::matcher::LabelMatcher;

pub const SEARCH_API_CONTENT_TYPE: &str = "application/x-ndjson; charset=utf-8";
pub const SEARCH_DEFAULT_LIMIT: usize = 100;
pub const SEARCH_DEFAULT_BATCH_SIZE: usize = 100;
pub const MAX_SEARCH_BATCH_SIZE: usize = 10000;
pub const MAX_SEARCH_TERMS_PER_REQUEST: usize = 32;
pub const STATUS_CLIENT_CLOSED_CONNECTION: u16 = 499;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchOrdering {
    ValueAsc,
    ValueDesc,
    ScoreDesc,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchRequest {
    pub terms: Vec<String>,
    pub case_sensitive: bool,
    pub fuzz_alg: u8,
    pub fuzz_threshold: i32,
    pub order_by: SearchOrdering,
    pub limit: usize,
    pub batch_size: usize,
    pub include_score: bool,
    pub include_metadata: bool,
    pub label_name: String,
    pub matchers: Vec<Vec<LabelMatcher>>,
    pub hints_limit: usize,
    pub start_ms: i64,
    pub end_ms: i64,
}

pub fn parse_bool_param(
    values: &BTreeMap<String, Vec<String>>,
    key: &str,
    default: bool,
) -> Result<bool, String> {
    match values.get(key).and_then(|values| values.first()) {
        None => Ok(default),
        Some(value) if value.is_empty() => Ok(default),
        Some(value) => match value.as_str() {
            "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
            "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
            _ => Err(format!(
                "invalid {key}: strconv.ParseBool: parsing {value:?}: invalid syntax"
            )),
        },
    }
}

pub fn parse_sort_order(
    sort_by: &str,
    sort_dir: &str,
    sort_dir_explicit: bool,
) -> Result<SearchOrdering, String> {
    match sort_by {
        "alpha" => match sort_dir {
            "asc" => Ok(SearchOrdering::ValueAsc),
            "dsc" | "desc" => Ok(SearchOrdering::ValueDesc),
            _ => Err(format!("invalid sort_dir {sort_dir:?} (allowed: asc, dsc)")),
        },
        "score" => {
            if sort_dir_explicit && !sort_dir.is_empty() {
                return Err("sort_dir cannot be combined with sort_by=score".into());
            }
            Ok(SearchOrdering::ScoreDesc)
        }
        _ => Err(format!(
            "invalid sort_by {sort_by:?} (allowed: alpha, score)"
        )),
    }
}

pub fn parse_search_matchers(raw: &[String]) -> Result<Vec<Vec<LabelMatcher>>, String> {
    let mut out = Vec::with_capacity(raw.len());
    for (idx, selector) in raw.iter().enumerate() {
        let (matchers, result) = parse_metric_selector(selector);
        result.map_err(|err| format!("invalid match[{idx}]={selector:?}: {err}"))?;
        out.push(matchers.unwrap_or_default());
    }
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct SearchTrailer {
    pub status: String,
    pub has_more: bool,
    pub returned: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SearchErrorEnvelope {
    pub status: String,
    #[serde(rename = "errorType")]
    pub error_type: String,
    pub error: String,
}

pub fn search_error_type(kind: SearchErrorKind) -> &'static str {
    match kind {
        SearchErrorKind::Canceled => "canceled",
        SearchErrorKind::Timeout => "timeout",
        SearchErrorKind::Internal => "internal",
        SearchErrorKind::BadData => "bad_data",
        SearchErrorKind::FeatureNotEnabled => "feature_not_enabled",
    }
}

pub fn search_error_status(kind: SearchErrorKind) -> u16 {
    match kind {
        SearchErrorKind::Canceled => STATUS_CLIENT_CLOSED_CONNECTION,
        SearchErrorKind::Timeout => 503,
        SearchErrorKind::BadData => 400,
        SearchErrorKind::FeatureNotEnabled => 404,
        SearchErrorKind::Internal => 500,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchErrorKind {
    Canceled,
    Timeout,
    Internal,
    BadData,
    FeatureNotEnabled,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SearchResultRecord {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score: Option<serde_json::Value>,
    #[serde(rename = "type", skip_serializing_if = "String::is_empty")]
    pub metric_type: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub help: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub unit: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HandlerSearchResult {
    pub value: String,
    pub score: f64,
    pub metric_type: String,
    pub help: String,
    pub unit: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SearchResponse {
    pub status: u16,
    pub content_type: String,
    pub body: String,
}

pub fn render_search_success(
    request: &SearchRequest,
    results: &[HandlerSearchResult],
    warnings: &[String],
    clamp_enforced: Option<usize>,
) -> SearchResponse {
    let mut lines = Vec::new();
    let mut emitted = 0_usize;
    let mut probe_hit = false;
    let probe_limit = request.limit;
    for batch in results.chunks(request.batch_size.max(1)) {
        let mut records = Vec::new();
        for result in batch {
            if request.limit > 0 && emitted == probe_limit {
                probe_hit = true;
                break;
            }
            let (name, value) = if request.label_name.is_empty() {
                (Some(result.value.clone()), None)
            } else {
                (None, Some(result.value.clone()))
            };
            let record = SearchResultRecord {
                name,
                value,
                score: request
                    .include_score
                    .then(|| serde_json::json!(result.score)),
                metric_type: if request.include_metadata {
                    result.metric_type.clone()
                } else {
                    String::new()
                },
                help: if request.include_metadata {
                    result.help.clone()
                } else {
                    String::new()
                },
                unit: if request.include_metadata {
                    result.unit.clone()
                } else {
                    String::new()
                },
            };
            records.push(record);
            emitted += 1;
        }
        if !records.is_empty() {
            let line = serde_json::json!({ "results": records });
            lines.push(serde_json::to_string(&line).unwrap_or_default());
        }
        if probe_hit {
            break;
        }
    }
    let has_more = probe_hit || clamp_enforced.is_some_and(|enforced| emitted >= enforced);
    let trailer = SearchTrailer {
        status: "success".into(),
        has_more,
        returned: emitted,
        warnings: warnings.to_vec(),
    };
    lines.push(serde_json::to_string(&trailer).unwrap_or_default());
    SearchResponse {
        status: 200,
        content_type: SEARCH_API_CONTENT_TYPE.into(),
        body: lines.join("\n") + "\n",
    }
}

pub fn render_search_error(
    kind: SearchErrorKind,
    message: &str,
    pre_flush: bool,
) -> SearchResponse {
    let envelope = SearchErrorEnvelope {
        status: "error".into(),
        error_type: search_error_type(kind).into(),
        error: message.into(),
    };
    let body = serde_json::to_string(&envelope).unwrap_or_default() + "\n";
    SearchResponse {
        status: search_error_status(kind),
        content_type: if pre_flush {
            "application/json".into()
        } else {
            SEARCH_API_CONTENT_TYPE.into()
        },
        body,
    }
}

pub fn render_search_error_trailer(message: &str, kind: SearchErrorKind) -> String {
    let envelope = SearchErrorEnvelope {
        status: "error".into(),
        error_type: search_error_type(kind).into(),
        error: message.into(),
    };
    serde_json::to_string(&envelope).unwrap_or_default() + "\n"
}

pub fn dispatch_search_over_matcher_sets<T, F>(
    matcher_sets: &[Vec<LabelMatcher>],
    mut run: F,
) -> Vec<T>
where
    T: Ord + Clone,
    F: FnMut(&[LabelMatcher]) -> Vec<T>,
{
    if matcher_sets.is_empty() {
        return run(&[]);
    }
    let mut merged = std::collections::BTreeSet::new();
    for matchers in matcher_sets {
        merged.extend(run(matchers));
    }
    merged.into_iter().collect()
}

pub fn parse_search_request(
    values: &BTreeMap<String, Vec<String>>,
    require_label_name: bool,
    now_ms: i64,
) -> Result<SearchRequest, String> {
    let get = |key: &str| {
        values
            .get(key)
            .and_then(|values| values.first())
            .map(String::as_str)
            .unwrap_or("")
    };
    let terms = values.get("search[]").cloned().unwrap_or_default();
    if terms.len() > MAX_SEARCH_TERMS_PER_REQUEST {
        return Err(format!(
            "too many search[] terms: got {}, maximum is {MAX_SEARCH_TERMS_PER_REQUEST}",
            terms.len()
        ));
    }
    let case_sensitive = parse_bool_param(values, "case_sensitive", true)?;
    let fuzz_alg = match get("fuzz_alg") {
        "" | "subsequence" => 0,
        "jarowinkler" => 1,
        other => {
            return Err(format!(
                "invalid fuzz_alg {other:?} (allowed: subsequence, jarowinkler)"
            ))
        }
    };
    let fuzz_threshold = if get("fuzz_threshold").is_empty() {
        0
    } else {
        let parsed: i32 = get("fuzz_threshold")
            .parse()
            .map_err(|err| format!("invalid fuzz_threshold: {err}"))?;
        if !(0..=100).contains(&parsed) {
            return Err(format!(
                "invalid fuzz_threshold: got {parsed} but must be between 0 and 100"
            ));
        }
        parsed
    };
    let sort_by = if get("sort_by").is_empty() {
        "alpha"
    } else {
        get("sort_by")
    };
    if sort_by == "score" && terms.is_empty() {
        return Err("sort_by=score requires search[] to be set".into());
    }
    let sort_dir_raw = get("sort_dir");
    let sort_dir = if sort_dir_raw.is_empty() {
        "asc"
    } else {
        sort_dir_raw
    };
    let order_by = parse_sort_order(sort_by, sort_dir, !sort_dir_raw.is_empty())?;
    let limit = if get("limit").is_empty() {
        SEARCH_DEFAULT_LIMIT
    } else {
        let parsed: i64 = get("limit")
            .parse()
            .map_err(|err| format!("invalid limit: {err}"))?;
        if parsed < 0 {
            return Err("invalid limit: must be >= 0".into());
        }
        parsed as usize
    };
    let batch_size = if get("batch_size").is_empty() {
        SEARCH_DEFAULT_BATCH_SIZE
    } else {
        let parsed: i64 = get("batch_size").parse().map_err(|_| {
            format!(
                "invalid batch_size {:?}: must be non-negative integer",
                get("batch_size")
            )
        })?;
        if parsed < 0 {
            return Err(format!(
                "invalid batch_size {:?}: must be non-negative integer",
                get("batch_size")
            ));
        }
        if parsed as usize > MAX_SEARCH_BATCH_SIZE {
            return Err(format!(
                "batch_size {parsed} exceeds maximum {MAX_SEARCH_BATCH_SIZE}"
            ));
        }
        if parsed > 0 {
            parsed as usize
        } else {
            SEARCH_DEFAULT_BATCH_SIZE
        }
    };
    let include_score = parse_bool_param(values, "include_score", false)?;
    let include_metadata = parse_bool_param(values, "include_metadata", false)?;
    let start_ms = if get("start").is_empty() {
        now_ms - 3600 * 1000
    } else {
        parse_search_time_ms(get("start")).map_err(|err| format!("invalid start: {err}"))?
    };
    let end_ms = if get("end").is_empty() {
        now_ms
    } else {
        parse_search_time_ms(get("end")).map_err(|err| format!("invalid end: {err}"))?
    };
    if end_ms < start_ms {
        return Err("end timestamp must not be before start timestamp".into());
    }
    let matchers = parse_search_matchers(values.get("match[]").map(Vec::as_slice).unwrap_or(&[]))?;
    let label_name = get("label").to_string();
    if require_label_name && label_name.is_empty() {
        return Err("missing required parameter \"label\"".into());
    }
    let hints_limit = if limit > 0 && limit < i64::MAX as usize {
        limit + 1
    } else {
        limit
    };
    Ok(SearchRequest {
        terms,
        case_sensitive,
        fuzz_alg,
        fuzz_threshold,
        order_by,
        limit,
        batch_size,
        include_score,
        include_metadata,
        label_name,
        matchers,
        hints_limit,
        start_ms,
        end_ms,
    })
}


/// Parses a Prometheus / Mimir `util.ParseTime` timestamp: float Unix seconds or RFC3339 -> ms.
pub fn parse_search_time_ms(s: &str) -> Result<i64, String> {
    if let Ok(secs) = s.parse::<f64>() {
        if !secs.is_finite() {
            return Err(format!("cannot parse {s:?} to a valid timestamp"));
        }
        let ms = (secs * 1000.0).round();
        if ms < i64::MIN as f64 || ms > i64::MAX as f64 {
            return Err(format!("cannot parse {s:?} to a valid timestamp"));
        }
        return Ok(ms as i64);
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp_millis());
    }
    Err(format!("cannot parse {s:?} to a valid timestamp"))
}
