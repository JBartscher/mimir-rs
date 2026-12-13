//! Ported from github.com/grafana/mimir/pkg/querier/metadata_handler.go

use std::collections::BTreeMap;

use serde::Serialize;

pub const STATUS_SUCCESS: &str = "success";
pub const STATUS_ERROR: &str = "error";

/// The metadata-specific part of the distributor interface.
pub trait MetadataSupplier {
    fn metrics_metadata(
        &self,
        limit: i32,
        limit_per_metric: i32,
        metric: &str,
    ) -> Result<Vec<MetricMetadata>, String>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricMetadata {
    pub metric_family: String,
    pub help: String,
    pub metadata_type: String,
    pub unit: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MetricMetadataEntry {
    #[serde(rename = "type")]
    pub metadata_type: String,
    pub help: String,
    pub unit: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MetadataSuccess {
    pub status: String,
    pub data: BTreeMap<String, Vec<MetricMetadataEntry>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MetadataError {
    pub status: String,
    pub error: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetadataResponse {
    Success(MetadataSuccess),
    Error(MetadataError),
}

impl MetadataResponse {
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Success(_) => 200,
            Self::Error(_) => 400,
        }
    }
}

/// Serves metric metadata held by Mimir for a tenant.
pub fn metadata_handler(supplier: &dyn MetadataSupplier, query: &str) -> MetadataResponse {
    let mut limit_raw: Option<String> = None;
    let mut limit_per_metric_raw: Option<String> = None;
    let mut metric: Option<String> = None;
    for (key, value) in form_pairs(query) {
        match key.as_str() {
            "limit" => {
                if limit_raw.is_none() {
                    limit_raw = Some(value);
                }
            }
            "limit_per_metric" => {
                if limit_per_metric_raw.is_none() {
                    limit_per_metric_raw = Some(value);
                }
            }
            "metric" if metric.is_none() => {
                metric = Some(value);
            }
            _ => {}
        }
    }
    let limit = match limit_raw.as_deref() {
        None | Some("") => -1,
        Some(v) => match v.parse::<i32>() {
            Ok(parsed) => parsed,
            Err(_) => return metadata_error("limit must be a number"),
        },
    };
    let limit_per_metric = match limit_per_metric_raw.as_deref() {
        None | Some("") => -1,
        Some(v) => match v.parse::<i32>() {
            Ok(parsed) => parsed,
            Err(_) => return metadata_error("limit_per_metric must be a number"),
        },
    };
    let metric = metric.unwrap_or_default();

    match supplier.metrics_metadata(limit, limit_per_metric, &metric) {
        Err(err) => metadata_error(&err),
        Ok(resp) => {
            let mut metrics: BTreeMap<String, Vec<MetricMetadataEntry>> = BTreeMap::new();
            for item in resp {
                let family = item.metric_family;
                let already_present = metrics.contains_key(&family);
                if !already_present && limit >= 0 && metrics.len() >= limit as usize {
                    break;
                }
                let entries = metrics
                    .entry(family)
                    .or_insert_with(|| Vec::with_capacity(1));
                if limit_per_metric > 0 && entries.len() >= limit_per_metric as usize {
                    continue;
                }
                entries.push(MetricMetadataEntry {
                    metadata_type: item.metadata_type,
                    help: item.help,
                    unit: item.unit,
                });
            }
            MetadataResponse::Success(MetadataSuccess {
                status: STATUS_SUCCESS.to_string(),
                data: metrics,
            })
        }
    }
}

fn metadata_error(message: &str) -> MetadataResponse {
    MetadataResponse::Error(MetadataError {
        status: STATUS_ERROR.to_string(),
        error: message.to_string(),
    })
}

fn percent_decode_form(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = |b: u8| match b {
                    b'0'..=b'9' => Some(b - b'0'),
                    b'a'..=b'f' => Some(b - b'a' + 10),
                    b'A'..=b'F' => Some(b - b'A' + 10),
                    _ => None,
                };
                if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn form_pairs(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (k, v) = part.split_once('=').unwrap_or((part, ""));
            (percent_decode_form(k), percent_decode_form(v))
        })
        .collect()
}
