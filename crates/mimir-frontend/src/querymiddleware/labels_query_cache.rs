//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/labels_query_cache.go.

use std::cmp::Ordering;
use std::time::Duration;

use mimir_promql::parse_metric_selector;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use crate::querymiddleware::generic_query_cache::{GenericQueryCache, HttpRequest};
use crate::querymiddleware::results_cache::{hash_cache_key, CacheKey};

pub const LABEL_NAMES_QUERY_CACHE_PREFIX: &str = "ln:";
pub const LABEL_VALUES_QUERY_CACHE_PREFIX: &str = "lv:";
pub const STRING_PARAM_SEPARATOR: char = '\0';
pub const MIN_TIME_MS: i64 = crate::querymiddleware::model_extra::MIN_TIME_MS;
pub const MAX_TIME_MS: i64 = crate::querymiddleware::model_extra::MAX_TIME_MS;

const TWO_HOURS_MS: i64 = 2 * 60 * 60 * 1000;

pub fn generate_labels_query_request_cache_key(
    mut start_time: i64,
    mut end_time: i64,
    label_name: &str,
    matcher_sets: &[Vec<LabelMatcher>],
    limit: u64,
) -> String {
    if start_time != MIN_TIME_MS {
        let reminder = start_time % TWO_HOURS_MS;
        if reminder != 0 {
            start_time -= reminder;
        }
    }
    if end_time != MAX_TIME_MS {
        let reminder = end_time % TWO_HOURS_MS;
        if reminder != 0 {
            end_time += TWO_HOURS_MS - reminder;
        }
    }

    let mut key = format!("{start_time}{STRING_PARAM_SEPARATOR}{end_time}");
    if !label_name.is_empty() {
        key.push(STRING_PARAM_SEPARATOR);
        key.push_str(label_name);
    }
    key.push(STRING_PARAM_SEPARATOR);
    key.push_str(&multi_matchers_string(matcher_sets));
    if limit > 0 {
        key.push(STRING_PARAM_SEPARATOR);
        key.push_str(&limit.to_string());
    }
    key
}

pub fn parse_request_matchers_param(
    values: &[String],
    param_name: &str,
) -> Result<Vec<Vec<LabelMatcher>>, String> {
    let mut matcher_sets = Vec::with_capacity(values.len());
    for value in values {
        let (matchers, result) = parse_metric_selector(value);
        let matchers = matchers.ok_or_else(|| {
            format!("invalid '{param_name}' parameter: failed to parse metric selector")
        })?;
        result.map_err(|err| format!("invalid '{param_name}' parameter: {err}"))?;
        matcher_sets.push(matchers);
    }
    for set in &mut matcher_sets {
        set.sort_by(compare_label_matchers);
    }
    matcher_sets.sort_by(|a, b| {
        for (left, right) in a.iter().zip(b) {
            let ordering = compare_label_matchers(left, right);
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        a.len().cmp(&b.len())
    });
    Ok(matcher_sets)
}

fn compare_label_matchers(a: &LabelMatcher, b: &LabelMatcher) -> Ordering {
    a.name
        .cmp(&b.name)
        .then_with(|| match_type_rank(b.match_type).cmp(&match_type_rank(a.match_type)))
        .then_with(|| a.value.cmp(&b.value))
}

fn match_type_rank(match_type: MatchType) -> i32 {
    match match_type {
        MatchType::Equal => 0,
        MatchType::NotEqual => 1,
        MatchType::RegexMatch => 2,
        MatchType::RegexNotMatch => 3,
    }
}

pub(super) fn cache_matcher_string(matcher: &LabelMatcher) -> String {
    use mimir_proto::compat::append_go_quote_str;
    use mimir_tsdb::labels::ValidationScheme;

    let mut text = String::new();
    if ValidationScheme::Legacy.is_valid_label_name(&matcher.name) {
        text.push_str(&matcher.name);
    } else {
        append_go_quote_str(&mut text, &matcher.name);
    }
    text.push_str(matcher.match_type.as_str());
    append_go_quote_str(&mut text, &matcher.value);
    text
}

pub fn multi_matchers_string(matcher_sets: &[Vec<LabelMatcher>]) -> String {
    let sets: Vec<String> = matcher_sets
        .iter()
        .map(|set| {
            let body = set
                .iter()
                .map(cache_matcher_string)
                .collect::<Vec<_>>()
                .join(",");
            format!("{{{body}}}")
        })
        .collect();
    sets.join(",")
}

#[derive(Clone, Debug)]
pub struct LabelValuesCacheKeyRequest {
    pub is_label_values: bool,
    pub start_ms: i64,
    pub end_ms: i64,
    pub label_name: String,
    pub matchers: Vec<String>,
    pub limit: u64,
}

impl LabelValuesCacheKeyRequest {
    pub fn cache_key(&self) -> Result<CacheKey, String> {
        let matcher_sets = parse_request_matchers_param(&self.matchers, "match[]")?;
        Ok(CacheKey {
            key: generate_labels_query_request_cache_key(
                self.start_ms,
                self.end_ms,
                &self.label_name,
                &matcher_sets,
                self.limit,
            ),
            prefix: if self.is_label_values {
                LABEL_VALUES_QUERY_CACHE_PREFIX.to_string()
            } else {
                LABEL_NAMES_QUERY_CACHE_PREFIX.to_string()
            },
        })
    }
}

pub fn label_values_cache_key(request: &LabelValuesCacheKeyRequest) -> Result<CacheKey, String> {
    request.cache_key()
}

pub fn labels_query_cache_round_tripper(
    cache: std::sync::Arc<dyn mimir_cache::Cache>,
    ttl: Duration,
    next: impl Fn(
            &HttpRequest,
        ) -> Result<
            crate::querymiddleware::generic_query_cache::HttpResponse,
            crate::querymiddleware::results_cache::ApiError,
        > + Send
        + Sync
        + 'static,
) -> Result<GenericQueryCache, String> {
    GenericQueryCache::new(
        cache,
        |request: &crate::querymiddleware::generic_query_cache::HttpRequest| {
            let parsed = LabelValuesCacheKeyRequest {
                is_label_values: request.path.contains("/api/v1/label/")
                    && request.path.ends_with("/values"),
                start_ms: request
                    .query("start")
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(MIN_TIME_MS),
                end_ms: request
                    .query("end")
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(MAX_TIME_MS),
                label_name: request
                    .path
                    .split("/api/v1/label/")
                    .nth(1)
                    .and_then(|rest| rest.strip_suffix("/values"))
                    .unwrap_or_default()
                    .to_string(),
                matchers: request
                    .query_params
                    .get("match[]")
                    .cloned()
                    .unwrap_or_default(),
                limit: request
                    .query("limit")
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(0),
            };
            parsed.cache_key()
        },
        move |_: &str| ttl,
        next,
        "label_names_and_values",
        None,
    )
}

#[allow(dead_code)]
fn _assert_cache_key(hash: String) -> String {
    hash_cache_key(&hash)
}
