//! Active native histogram metrics sharding middleware.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_active_native_histogram_metrics.go.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::limits::Limits;
use super::roundtrip::{APIError, APIErrorType, Context, MiddlewareError, RoundTripper};
use super::shard_by_series_base::{
    dispatch_sharded_requests, ShardBySeriesBase, ShardStats, SHARD_COUNT_TOO_LOW,
};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ActiveMetricWithBucketCount {
    #[serde(default)]
    pub metric: String,
    #[serde(default)]
    pub series_count: u64,
    #[serde(default)]
    pub bucket_count: u64,
    #[serde(default)]
    pub avg_bucket_count: f64,
    #[serde(default)]
    pub min_bucket_count: u64,
    #[serde(default)]
    pub max_bucket_count: u64,
}

impl ActiveMetricWithBucketCount {
    pub fn update_average(&mut self) {
        self.avg_bucket_count = self.bucket_count as f64 / self.series_count as f64;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ActiveNativeHistogramMetricsResponse {
    #[serde(default)]
    pub data: Option<Vec<ActiveMetricWithBucketCount>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

pub struct ShardActiveNativeHistogramMetricsMiddleware {
    pub base: ShardBySeriesBase,
}

impl ShardActiveNativeHistogramMetricsMiddleware {
    pub fn new(
        upstream: Arc<dyn RoundTripper>,
        max_concurrency: usize,
        limits: Arc<dyn Limits>,
    ) -> Self {
        Self {
            base: ShardBySeriesBase {
                upstream,
                limits,
                max_concurrency,
                request_framed_responses: false,
            },
        }
    }

    pub fn round_trip(
        &self,
        ctx: &Context,
        req: &http::Request<Vec<u8>>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let Some(reqs) = self.base.sharded_requests(ctx, req)? else {
            return self.base.upstream.round_trip(req);
        };
        let encoding = req
            .headers()
            .get("Accept-Encoding")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        self.merge_responses_with_context(ctx, reqs, &encoding)
    }

    pub fn merge_responses(
        &self,
        reqs: Vec<http::Request<Vec<u8>>>,
        encoding: &str,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        self.merge_responses_with_context(&Context::background(), reqs, encoding)
    }

    pub fn merge_responses_with_context(
        &self,
        ctx: &Context,
        reqs: Vec<http::Request<Vec<u8>>>,
        encoding: &str,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        let mut merged: BTreeMap<String, ActiveMetricWithBucketCount> = BTreeMap::new();
        let mut error = String::new();
        struct StopOnDrop(Arc<AtomicBool>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let stop = StopOnDrop(Arc::new(AtomicBool::new(false)));
        let results = dispatch_sharded_requests(
            self.base.upstream.clone(),
            reqs,
            self.base.max_concurrency,
            stop.0.clone(),
            |upstream, req| {
                let stats = ShardStats::start(req);
                (stats, upstream.round_trip(req))
            },
        );
        loop {
            if let Some(cause) = ctx.cancel_cause() {
                error = format!(
                    "error merging partial responses: aborted streaming because context was cancelled: {cause}"
                );
                break;
            }
            let Ok((stats, response)) = results.recv() else {
                break;
            };
            let response = response?;
            if response.status() == http::StatusCode::PAYLOAD_TOO_LARGE {
                return Err(APIError::new(
                    APIErrorType::TooLargeEntry,
                    format!("{SHARD_COUNT_TOO_LOW}: try increasing the requested shard count"),
                )
                .into());
            }
            if response.status() != http::StatusCode::OK {
                return Err(MiddlewareError::internal(format!(
                    "received unexpected response from upstream: status {}, body: {}",
                    response.status().as_u16(),
                    String::from_utf8_lossy(response.body())
                )));
            }
            match decode_partial(response.body()) {
                Ok(items) => {
                    stats.merge();
                    for item in items {
                        if item.metric.is_empty() {
                            continue;
                        }
                        let entry = merged.entry(item.metric.clone()).or_insert_with(|| {
                            ActiveMetricWithBucketCount {
                                metric: item.metric.clone(),
                                min_bucket_count: item.min_bucket_count,
                                ..Default::default()
                            }
                        });
                        entry.series_count += item.series_count;
                        entry.bucket_count += item.bucket_count;
                        entry.min_bucket_count = entry.min_bucket_count.min(item.min_bucket_count);
                        entry.max_bucket_count = entry.max_bucket_count.max(item.max_bucket_count);
                    }
                }
                Err(err) => error = format!("error merging partial responses: {err}"),
            }
        }
        let mut response = ActiveNativeHistogramMetricsResponse::default();
        let status = if error.is_empty() {
            if !merged.is_empty() {
                for item in merged.values_mut() {
                    item.update_average();
                }
                response.data = Some(merged.into_values().collect());
            }
            http::StatusCode::OK
        } else {
            response.status = "error".to_string();
            response.error = error;
            http::StatusCode::INTERNAL_SERVER_ERROR
        };
        let mut body = serde_json::to_vec(&response)
            .map_err(|err| MiddlewareError::internal(err.to_string()))?;
        let mut builder = http::Response::builder()
            .status(status)
            .header("Content-Type", "application/json");
        if encoding == "snappy" {
            builder = builder.header("Content-Encoding", "snappy");
            body = snap::raw::Encoder::new()
                .compress_vec(&body)
                .map_err(|err| MiddlewareError::internal(err.to_string()))?;
        }
        builder
            .body(body)
            .map_err(|err| MiddlewareError::internal(err.to_string()))
    }
}

fn decode_partial(body: &[u8]) -> Result<Vec<ActiveMetricWithBucketCount>, String> {
    let value: serde_json::Value = serde_json::from_slice(body).map_err(|err| err.to_string())?;
    if let Some(error) = value.get("error").and_then(|error| error.as_str()) {
        return Err(format!("error in partial response: {error}"));
    }
    let data = value
        .get("data")
        .ok_or_else(|| "expected data field at top level".to_string())?;
    let items = data
        .as_array()
        .ok_or_else(|| "expected data field to contain an array".to_string())?;
    serde_json::from_value(serde_json::Value::Array(items.clone())).map_err(|err| err.to_string())
}
