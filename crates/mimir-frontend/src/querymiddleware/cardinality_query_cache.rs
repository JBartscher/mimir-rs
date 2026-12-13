//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/cardinality_query_cache.go.

use std::time::Duration;

use crate::querymiddleware::generic_query_cache::GenericQueryCache;
use crate::querymiddleware::results_cache::CacheKey;

pub const CARDINALITY_LABEL_NAMES_QUERY_CACHE_PREFIX: &str = "cn:";
pub const CARDINALITY_LABEL_VALUES_QUERY_CACHE_PREFIX: &str = "cv:";
pub const CARDINALITY_ACTIVE_SERIES_QUERY_CACHE_PREFIX: &str = "ca:";

pub fn cardinality_label_names_query_cache_prefix() -> &'static str {
    CARDINALITY_LABEL_NAMES_QUERY_CACHE_PREFIX
}

pub fn cardinality_label_values_query_cache_prefix() -> &'static str {
    CARDINALITY_LABEL_VALUES_QUERY_CACHE_PREFIX
}

pub fn cardinality_active_series_query_cache_prefix() -> &'static str {
    CARDINALITY_ACTIVE_SERIES_QUERY_CACHE_PREFIX
}

pub fn cardinality_cache_key(
    path: &str,
    params: &CardinalityRequestParams,
) -> Result<CacheKey, String> {
    if path.ends_with("/api/v1/cardinality/label_names") {
        Ok(CacheKey {
            key: params.label_names_key(),
            prefix: CARDINALITY_LABEL_NAMES_QUERY_CACHE_PREFIX.to_string(),
        })
    } else if path.ends_with("/api/v1/cardinality/label_values") {
        Ok(CacheKey {
            key: params.label_values_key(),
            prefix: CARDINALITY_LABEL_VALUES_QUERY_CACHE_PREFIX.to_string(),
        })
    } else if path.ends_with("/api/v1/cardinality/active_series") {
        Ok(CacheKey {
            key: params.active_series_key(),
            prefix: CARDINALITY_ACTIVE_SERIES_QUERY_CACHE_PREFIX.to_string(),
        })
    } else {
        Err("unknown cardinality API endpoint".to_string())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CardinalityRequestParams {
    pub selector: String,
    pub label_names: Vec<String>,
    pub limit: Option<u64>,
    pub count_method: Option<String>,
}

impl CardinalityRequestParams {
    pub fn label_names_key(&self) -> String {
        let mut key = matchers_string(&self.selector);
        key.push('\0');
        key.push_str(self.count_method.as_deref().unwrap_or("inmemory"));
        key.push('\0');
        key.push_str(&self.limit.unwrap_or(20).to_string());
        key
    }

    pub fn label_values_key(&self) -> String {
        let mut names = self.label_names.clone();
        names.sort();
        let mut key = names.join("\u{1}");
        key.push('\0');
        key.push_str(&matchers_string(&self.selector));
        key.push('\0');
        key.push_str(self.count_method.as_deref().unwrap_or("inmemory"));
        key.push('\0');
        key.push_str(&self.limit.unwrap_or(20).to_string());
        key
    }

    pub fn active_series_key(&self) -> String {
        matchers_string(&self.selector)
    }
}

fn matchers_string(selector: &str) -> String {
    if selector.is_empty() {
        return String::new();
    }
    match mimir_promql::parse_metric_selector(selector) {
        (Some(mut matchers), Ok(())) => {
            matchers.sort_by(|a, b| {
                a.name
                    .cmp(&b.name)
                    .then_with(|| {
                        matcher_type_rank(a.match_type).cmp(&matcher_type_rank(b.match_type))
                    })
                    .then_with(|| a.value.cmp(&b.value))
            });
            matchers
                .iter()
                .map(super::labels_query_cache::cache_matcher_string)
                .collect::<Vec<_>>()
                .join("\u{1}")
        }
        _ => selector.to_string(),
    }
}

fn matcher_type_rank(match_type: mimir_tsdb::matcher::MatchType) -> i32 {
    match match_type {
        mimir_tsdb::matcher::MatchType::Equal => 0,
        mimir_tsdb::matcher::MatchType::NotEqual => 1,
        mimir_tsdb::matcher::MatchType::RegexMatch => 2,
        mimir_tsdb::matcher::MatchType::RegexNotMatch => 3,
    }
}

pub fn cardinality_query_cache_round_tripper(
    cache: std::sync::Arc<dyn mimir_cache::Cache>,
    ttl: Duration,
    next: impl Fn(
            &crate::querymiddleware::generic_query_cache::HttpRequest,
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
            let params = CardinalityRequestParams {
                selector: request.query("selector").unwrap_or_default().to_string(),
                label_names: request
                    .query_params
                    .get("label_names[]")
                    .cloned()
                    .unwrap_or_default(),
                limit: request
                    .query("limit")
                    .and_then(|value| value.parse::<u64>().ok()),
                count_method: request.query("count_method").map(str::to_string),
            };
            cardinality_cache_key(&request.path, &params)
        },
        move |_: &str| ttl,
        next,
        "cardinality",
        None,
    )
}
