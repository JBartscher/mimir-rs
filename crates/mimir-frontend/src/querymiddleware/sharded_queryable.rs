//! Sharded queryable that executes embedded queries from the query sharding AST.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/sharded_queryable.go.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use mimir_promql::Expr;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::FloatSample;
use mimir_proto::queryrangepb::{PrometheusHeader, PrometheusResponse, SampleStream};

use super::astmapper::embedded::{
    EmbeddedQuery, JsonCodec, EMBEDDED_QUERIES_LABEL_NAME, EMBEDDED_QUERIES_METRIC_NAME,
};
use super::roundtrip::{MetricsQueryHandler, MetricsQueryRequest, MiddlewareError};

pub const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct EmbeddedSeries {
    pub labels: Vec<LabelAdapter>,
    pub samples: Vec<FloatSample>,
    pub histograms: Vec<mimir_proto::cortexpb::FloatHistogramPair>,
}

#[derive(Clone, Debug, Default)]
pub struct SeriesSet {
    pub series: Vec<EmbeddedSeries>,
    pub index: usize,
    pub err: Option<String>,
}

impl SeriesSet {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn error(err: impl Into<String>) -> Self {
        Self {
            err: Some(err.into()),
            ..Self::default()
        }
    }

    // Mirrors the upstream Go SeriesSet.Next() API; use as an iterator is not intended.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> bool {
        if self.index >= self.series.len() {
            return false;
        }
        self.index += 1;
        true
    }

    pub fn at(&self) -> Option<&EmbeddedSeries> {
        self.series.get(self.index.saturating_sub(1))
    }

    pub fn err(&self) -> Option<&str> {
        self.err.as_deref()
    }
}

#[derive(Clone, Debug, Default)]
pub struct ResponseHeadersTracker {
    headers: Arc<Mutex<BTreeMap<String, Vec<String>>>>,
}

impl ResponseHeadersTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn merge_headers(&self, headers: &[PrometheusHeader]) {
        let mut current = self.headers.lock().unwrap_or_else(|err| err.into_inner());
        for header in headers {
            let values = current.entry(header.name.clone()).or_default();
            for value in &header.values {
                if !values.contains(value) {
                    values.push(value.clone());
                }
            }
        }
    }

    pub fn get_headers(&self) -> Vec<PrometheusHeader> {
        self.headers
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .iter()
            .map(|(name, values)| PrometheusHeader {
                name: name.clone(),
                values: values.clone(),
            })
            .collect()
    }
}

pub trait AnnotationAccumulator {
    fn add_infos(&self, infos: &[String]);
    fn add_warnings(&self, warnings: &[String]);
}

impl<F> AnnotationAccumulator for F
where
    F: Fn(&[String], &[String]) + Send + Sync,
{
    fn add_infos(&self, _infos: &[String]) {}

    fn add_warnings(&self, _warnings: &[String]) {}
}

#[derive(Clone)]
pub struct ShardedQueryable {
    pub req: MetricsQueryRequest,
    pub handler: Arc<dyn MetricsQueryHandler>,
    pub response_headers: ResponseHeadersTracker,
}

impl ShardedQueryable {
    pub fn new(req: MetricsQueryRequest, handler: Arc<dyn MetricsQueryHandler>) -> Self {
        Self {
            req,
            handler,
            response_headers: ResponseHeadersTracker::new(),
        }
    }

    pub fn querier(&self) -> ShardedQuerier {
        ShardedQuerier {
            req: self.req.clone(),
            handler: self.handler.clone(),
            response_headers: self.response_headers.clone(),
        }
    }

    pub fn get_response_headers(&self) -> Vec<PrometheusHeader> {
        self.response_headers.get_headers()
    }
}

pub struct ShardedQuerier {
    pub req: MetricsQueryRequest,
    pub handler: Arc<dyn MetricsQueryHandler>,
    pub response_headers: ResponseHeadersTracker,
}

impl ShardedQuerier {
    pub fn select(&self, matchers: &[(&str, &str)]) -> SeriesSet {
        let mut is_embedded = false;
        let mut embedded_query = String::new();
        for (name, value) in matchers {
            if *name == "__name__" && *value == EMBEDDED_QUERIES_METRIC_NAME {
                is_embedded = true;
            }
            if *name == EMBEDDED_QUERIES_LABEL_NAME {
                embedded_query = (*value).to_string();
            }
        }
        if !is_embedded {
            return SeriesSet::error(
                "shardedQuerier is expecting embedded queries but didn't find any",
            );
        }
        if embedded_query.is_empty() {
            return SeriesSet::error("missing embedded query");
        }
        let queries = match JsonCodec::decode(&embedded_query) {
            Ok(queries) => queries,
            Err(err) => return SeriesSet::error(err),
        };
        self.handle_embedded_queries(&queries, 0)
    }

    fn handle_embedded_queries(&self, queries: &[EmbeddedQuery], step_ms: i64) -> SeriesSet {
        let results: Vec<Result<Vec<SampleStream>, String>> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(queries.len());
            for query in queries {
                let req = self.req.with_expr(query.expr.clone());
                let handler = self.handler.clone();
                handles.push(scope.spawn(move || {
                    let req = req.map_err(|err| err.to_string())?;
                    let response = handler
                        .do_req(&Default::default(), &req)
                        .map_err(|err| err.to_string())?;
                    let Some(prom_response) = response.get_prometheus_response() else {
                        return Err("expected a Prometheus response".to_string());
                    };
                    response_to_samples(prom_response)
                }));
            }
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or_else(|_| Err("embedded query panicked".to_string()))
                })
                .collect()
        });
        let mut streams = Vec::with_capacity(results.len());
        for result in results {
            match result {
                Ok(result) => streams.push(result),
                Err(err) => return SeriesSet::error(err),
            }
        }
        new_series_set_from_embedded_queries_results(&streams, step_ms)
    }
}

pub fn response_to_samples(resp: &PrometheusResponse) -> Result<Vec<SampleStream>, String> {
    if !resp.error.is_empty() {
        return Err(resp.error.clone());
    }
    let Some(data) = &resp.data else {
        return Err("response data is nil".to_string());
    };
    match data.result_type.as_str() {
        "string" | "scalar" | "vector" | "matrix" => Ok(data.result.clone()),
        other => Err(format!(
            "Invalid promql.Value type: [{other}]. Only string, scalar, vector and matrix supported"
        )),
    }
}

pub fn new_series_set_from_embedded_queries_results(
    results: &[Vec<SampleStream>],
    step: i64,
) -> SeriesSet {
    let mut series = Vec::new();
    for result in results {
        for stream in result {
            let mut samples = Vec::with_capacity(stream.samples.len() + 2);
            for (idx, sample) in stream.samples.iter().enumerate() {
                if step > 0
                    && idx > 0
                    && sample.timestamp_ms > stream.samples[idx - 1].timestamp_ms + step
                {
                    samples.push(FloatSample {
                        value: f64::from_bits(STALE_NAN_BITS),
                        timestamp_ms: stream.samples[idx - 1].timestamp_ms + step,
                    });
                }
                samples.push(*sample);
            }
            if !samples.is_empty() && step > 0 {
                let last = samples.last().map(|s| s.timestamp_ms).unwrap_or(0);
                samples.push(FloatSample {
                    value: f64::from_bits(STALE_NAN_BITS),
                    timestamp_ms: last + step,
                });
            }
            let mut histograms = Vec::new();
            for (idx, histogram) in stream.histograms.iter().enumerate() {
                if step > 0
                    && idx > 0
                    && histogram.timestamp_ms > stream.histograms[idx - 1].timestamp_ms + step
                {
                    histograms.push(mimir_proto::cortexpb::FloatHistogramPair {
                        histogram: None,
                        timestamp_ms: stream.histograms[idx - 1].timestamp_ms + step,
                    });
                }
                histograms.push(histogram.clone());
            }
            if !histograms.is_empty() && step > 0 {
                let last = histograms.last().map(|h| h.timestamp_ms).unwrap_or(0);
                histograms.push(mimir_proto::cortexpb::FloatHistogramPair {
                    histogram: None,
                    timestamp_ms: last + step,
                });
            }
            series.push(EmbeddedSeries {
                labels: stream.labels.clone(),
                samples,
                histograms,
            });
        }
    }
    series.sort_by_key(|a| label_key(&a.labels));
    SeriesSet {
        series,
        index: 0,
        err: None,
    }
}

fn label_key(labels: &[LabelAdapter]) -> String {
    labels
        .iter()
        .map(|label| format!("{}={}", label.name, label.value))
        .collect::<Vec<_>>()
        .join(",")
}

#[allow(dead_code)]
fn error_from(err: MiddlewareError) -> String {
    err.to_string()
}

#[allow(dead_code)]
fn expr_of(query: &EmbeddedQuery) -> &Expr {
    &query.expr
}
