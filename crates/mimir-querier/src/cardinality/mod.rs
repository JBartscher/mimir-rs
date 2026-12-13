//! Ported from github.com/grafana/mimir/pkg/cardinality/request.go

use mimir_promql::parse::parse_metric_selector;
use mimir_tsdb::matcher::LabelMatcher;

pub const MIN_LIMIT: usize = 0;
pub const MAX_LIMIT: usize = 500;
pub const DEFAULT_LIMIT: usize = 20;

const PARAM_SEPARATOR: char = '\u{0}';
const VALUE_SEPARATOR: char = '\u{1}';

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CountMethod {
    InMemory,
    Active,
}

impl CountMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InMemory => "inmemory",
            Self::Active => "active",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "active" => Ok(Self::Active),
            "inmemory" => Ok(Self::InMemory),
            _ => Err(format!(
                "invalid 'count_method' param '{value}'. valid options are: [active,inmemory]"
            )),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LabelNamesRequest {
    pub matchers: Vec<LabelMatcher>,
    pub count_method: Option<CountMethod>,
    pub limit: usize,
}

impl std::fmt::Display for LabelNamesRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write_matchers(f, &self.matchers)?;
        write!(
            f,
            "{PARAM_SEPARATOR}{}",
            self.count_method.unwrap_or(CountMethod::InMemory).as_str()
        )?;
        write!(f, "{PARAM_SEPARATOR}{}", self.limit)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LabelValuesRequest {
    pub label_names: Vec<String>,
    pub matchers: Vec<LabelMatcher>,
    pub count_method: Option<CountMethod>,
    pub limit: usize,
}

impl std::fmt::Display for LabelValuesRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (idx, name) in self.label_names.iter().enumerate() {
            if idx > 0 {
                write!(f, "{VALUE_SEPARATOR}")?;
            }
            f.write_str(name)?;
        }
        write!(f, "{PARAM_SEPARATOR}")?;
        write_matchers(f, &self.matchers)?;
        write!(
            f,
            "{PARAM_SEPARATOR}{}",
            self.count_method.unwrap_or(CountMethod::InMemory).as_str()
        )?;
        write!(f, "{PARAM_SEPARATOR}{}", self.limit)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ActiveSeriesRequest {
    pub matchers: Vec<LabelMatcher>,
}

impl std::fmt::Display for ActiveSeriesRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write_matchers(f, &self.matchers)
    }
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct ActiveMetricWithBucketCount {
    pub metric: String,
    pub series_count: u64,
    pub bucket_count: u64,
    pub avg_bucket_count: f64,
    pub min_bucket_count: u64,
    pub max_bucket_count: u64,
}

fn write_matchers(f: &mut std::fmt::Formatter<'_>, matchers: &[LabelMatcher]) -> std::fmt::Result {
    for (idx, matcher) in matchers.iter().enumerate() {
        if idx > 0 {
            write!(f, "{VALUE_SEPARATOR}")?;
        }
        write!(f, "{matcher}")?;
    }
    Ok(())
}

fn decode_limit(values: &[(String, String)], tenant_max_limit: usize) -> Result<usize, String> {
    let mut params = values.iter().filter(|(key, _)| key == "limit");
    let Some((_, value)) = params.next() else {
        return Ok(DEFAULT_LIMIT);
    };
    if params.next().is_some() {
        return Err("multiple 'limit' params are not allowed".into());
    }
    let parsed: i64 = value.parse().map_err(|err| format!("{err}"))?;
    if parsed < 0 {
        return Err(format!("'limit' param cannot be less than '{MIN_LIMIT}'"));
    }
    let limit = parsed as usize;
    if tenant_max_limit > 0 && limit > tenant_max_limit {
        return Err(format!(
            "'limit' param cannot be greater than '{tenant_max_limit}'"
        ));
    }
    Ok(limit)
}

fn decode_count_method(values: &[(String, String)]) -> Result<CountMethod, String> {
    match values.iter().find(|(key, _)| key == "count_method") {
        Some((_, value)) => CountMethod::parse(value),
        None => Ok(CountMethod::InMemory),
    }
}

fn decode_matchers(values: &[(String, String)]) -> Result<Vec<LabelMatcher>, String> {
    let mut selectors = values.iter().filter(|(key, _)| key == "selector");
    let Some((_, selector)) = selectors.next() else {
        return Ok(Vec::new());
    };
    if selectors.next().is_some() {
        return Err("multiple 'selector' params are not allowed".into());
    }
    let (matchers, result) = parse_metric_selector(selector);
    result.map_err(|err| format!("failed to parse selector: {err}"))?;
    let mut matchers = matchers.unwrap_or_default();
    matchers.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then(a.match_type.as_str().cmp(b.match_type.as_str()))
            .then(a.value.cmp(&b.value))
    });
    Ok(matchers)
}

fn decode_label_names(values: &[(String, String)]) -> Result<Vec<String>, String> {
    let mut names: Vec<String> = values
        .iter()
        .filter(|(key, _)| key == "label_names[]")
        .map(|(_, value)| value.clone())
        .collect();
    if names.is_empty() {
        return Err("'label_names[]' param is required".into());
    }
    for name in &names {
        if !valid_label_name(name) {
            return Err(format!("invalid 'label_names' param '{name}'"));
        }
    }
    names.sort();
    Ok(names)
}

fn valid_label_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

pub fn decode_label_names_request(
    values: &[(String, String)],
    tenant_max_limit: usize,
) -> Result<LabelNamesRequest, String> {
    Ok(LabelNamesRequest {
        matchers: decode_matchers(values)?,
        count_method: Some(decode_count_method(values)?),
        limit: decode_limit(values, tenant_max_limit)?,
    })
}

pub fn decode_label_values_request(
    values: &[(String, String)],
    tenant_max_limit: usize,
) -> Result<LabelValuesRequest, String> {
    Ok(LabelValuesRequest {
        label_names: decode_label_names(values)?,
        matchers: decode_matchers(values)?,
        count_method: Some(decode_count_method(values)?),
        limit: decode_limit(values, tenant_max_limit)?,
    })
}

pub fn decode_active_series_request(
    values: &[(String, String)],
) -> Result<ActiveSeriesRequest, String> {
    if !values.iter().any(|(key, _)| key == "selector") {
        return Err("missing 'selector' parameter".into());
    }
    Ok(ActiveSeriesRequest {
        matchers: decode_matchers(values)?,
    })
}
