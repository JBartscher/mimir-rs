//! Ported from pkg/frontend/querymiddleware/{sharded_queryable,querysharding}.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use super::super::roundtrip::{HandlerResult, MetricsQueryRequest, MiddlewareError, Response};
use mimir_promql::engine::{
    storage::{SeriesSet, VecSeriesSet},
    Engine, EngineOpts, Querier, Queryable, StaticSeries, StorageSample, StorageSeries, Value,
};
use mimir_proto::{
    compat::LabelAdapter,
    cortexpb::{self, FloatHistogramPair, FloatSample},
    queryrangepb::{PrometheusData, PrometheusResponse, SampleStream},
};
use mimir_tsdb::{
    chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan},
    labels::{Label, Labels},
    matcher::LabelMatcher,
};

type SelectorKey = Vec<(String, String, String)>;
fn selector_key(matchers: &[LabelMatcher]) -> SelectorKey {
    let mut key: Vec<_> = matchers
        .iter()
        .map(|m| (m.name.clone(), m.match_type.to_string(), m.value.clone()))
        .collect();
    key.sort_unstable();
    key
}

struct Materialized(HashMap<SelectorKey, StaticSeries>);
struct MaterializedQuerier(HashMap<SelectorKey, Box<dyn Querier>>);
impl Queryable for Materialized {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        let mut children = HashMap::new();
        for (key, series) in &self.0 {
            children.insert(key.clone(), series.querier(mint, maxt)?);
        }
        Ok(Box::new(MaterializedQuerier(children)))
    }
}
impl Querier for MaterializedQuerier {
    fn select(&self, sort: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        match self.0.get(&selector_key(matchers)) {
            Some(data) => data.select(sort, &[]),
            None => Box::new(
                VecSeriesSet::new(Vec::new())
                    .with_error("no materialized data for selector".into()),
            ),
        }
    }
}

pub(crate) fn evaluate_materialized(
    req: &MetricsQueryRequest,
    entries: Vec<(Vec<LabelMatcher>, Vec<SampleStream>)>,
) -> HandlerResult {
    let mut selectors = HashMap::new();
    for (matchers, streams) in entries {
        let mut series = Vec::new();
        for stream in streams {
            let labels = Labels::from_labels(
                stream
                    .labels
                    .into_iter()
                    .map(|l| Label::new(l.name, l.value))
                    .collect(),
            );
            let mut samples: Vec<StorageSample> = stream
                .samples
                .into_iter()
                .map(|s| StorageSample {
                    t: s.timestamp_ms,
                    f: s.value,
                    ..Default::default()
                })
                .collect();
            for h in stream.histograms {
                let histogram = h
                    .histogram
                    .ok_or_else(|| MiddlewareError::internal("nil histogram in child response"))?;
                samples.push(StorageSample {
                    t: h.timestamp_ms,
                    fh: Some(from_proto(histogram)),
                    ..Default::default()
                });
            }
            samples.sort_by_key(|s| s.t);
            series.push(Box::new(StorageSeries::new(labels, samples))
                as Box<dyn mimir_promql::engine::StorageSeriesTrait>);
        }
        series.sort_by(|a, b| a.labels().cmp(b.labels()));
        selectors.insert(selector_key(&matchers), StaticSeries::new(series));
    }
    // Child responses contain evaluated samples, not raw observations. Never
    // fill a missing evaluation step from an earlier one using lookback.
    let engine = Engine::new(EngineOpts {
        lookback_delta: Duration::from_millis(1),
        enable_experimental_functions: true,
        enable_binop_fill_modifiers: true,
        enable_unquoted_utf8_names: true,
        ..Default::default()
    });
    let storage = Arc::new(Materialized(selectors));
    let text = req.get_query();
    let query = match req {
        MetricsQueryRequest::Instant(r) => engine.new_instant_query(storage, None, &text, r.time),
        MetricsQueryRequest::Range(r) => {
            engine.new_range_query(storage, None, &text, r.start, r.end, r.step)
        }
        _ => return Err(MiddlewareError::internal("unsupported query type")),
    }
    .map_err(|e| MiddlewareError::bad_data(e.to_string()))?;
    let mut result = query.exec();
    query.close();
    if let Some(err) = result.error {
        return Err(super::map_engine_error(MiddlewareError::from(
            err.to_string(),
        )));
    }
    let value = result
        .value
        .ok_or_else(|| MiddlewareError::internal("missing query result"))?;
    let result_type = value.value_type().to_string();
    let streams = match value {
        Value::Vector(v) => v
            .into_iter()
            .map(|s| {
                let mut stream = SampleStream {
                    labels: labels_to_proto(s.metric),
                    ..Default::default()
                };
                if let Some(h) = s.h {
                    stream.histograms.push(histogram_pair(s.t, h));
                } else {
                    stream.samples.push(float(s.t, s.f));
                }
                stream
            })
            .collect(),
        Value::Matrix(m) => m
            .into_iter()
            .map(|s| SampleStream {
                labels: labels_to_proto(s.metric),
                samples: s.floats.into_iter().map(|p| float(p.t, p.f)).collect(),
                histograms: s
                    .histograms
                    .into_iter()
                    .map(|p| histogram_pair(p.t, p.h))
                    .collect(),
            })
            .collect(),
        Value::Scalar(s) => vec![SampleStream {
            samples: vec![float(s.t, s.v)],
            ..Default::default()
        }],
        Value::String(s) => vec![SampleStream {
            labels: vec![LabelAdapter::new("value", s.v)],
            samples: vec![float(s.t, 0.)],
            ..Default::default()
        }],
    };
    let (warnings, infos) = result.warnings.as_strings("", 0, 0);
    Ok(Response::Prometheus(PrometheusResponse {
        status: "success".into(),
        data: Some(PrometheusData {
            result_type,
            result: streams,
        }),
        warnings,
        infos,
        ..Default::default()
    }))
}

fn labels_to_proto(labels: Labels) -> Vec<LabelAdapter> {
    labels
        .to_vec()
        .into_iter()
        .map(|l| LabelAdapter::new(l.name, l.value))
        .collect()
}
fn float(timestamp_ms: i64, value: f64) -> FloatSample {
    FloatSample {
        timestamp_ms,
        value,
    }
}

fn from_proto(h: cortexpb::FloatHistogram) -> FloatHistogram {
    let span = |s: cortexpb::BucketSpan| HistogramSpan {
        offset: s.offset,
        length: s.length,
    };
    FloatHistogram {
        counter_reset_hint: CounterResetHint::from_u8(
            u8::try_from(h.counter_reset_hint).unwrap_or(0),
        ),
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h.positive_spans.into_iter().map(span).collect(),
        negative_spans: h.negative_spans.into_iter().map(span).collect(),
        positive_buckets: h.positive_buckets,
        negative_buckets: h.negative_buckets,
        custom_values: h.custom_values,
    }
}
fn histogram_pair(timestamp_ms: i64, h: FloatHistogram) -> FloatHistogramPair {
    let span = |s: HistogramSpan| cortexpb::BucketSpan {
        offset: s.offset,
        length: s.length,
    };
    FloatHistogramPair {
        timestamp_ms,
        histogram: Some(cortexpb::FloatHistogram {
            counter_reset_hint: h.counter_reset_hint as u32,
            schema: h.schema,
            zero_threshold: h.zero_threshold,
            zero_count: h.zero_count,
            count: h.count,
            sum: h.sum,
            positive_spans: h.positive_spans.into_iter().map(span).collect(),
            negative_spans: h.negative_spans.into_iter().map(span).collect(),
            positive_buckets: h.positive_buckets,
            negative_buckets: h.negative_buckets,
            custom_values: h.custom_values,
        }),
    }
}
