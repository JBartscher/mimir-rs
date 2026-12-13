//! JSON response codec.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/codec_json.go
//! and the jsoniter hooks in model_extra.go.

use std::collections::{BTreeMap, HashMap};

use mimir_proto::compat::{
    compare_label_adapters, from_label_adapters_to_key_string, LabelAdapter,
};
use mimir_proto::cortexpb::{FloatHistogram, FloatSample};
use mimir_proto::queryrangepb::{
    NodeQueryCost, PrometheusData, PrometheusHeader, PrometheusResponse, SampleStream,
};
use serde_json::{json, Map, Value};

use super::roundtrip::{PrometheusLabelsResponse, PrometheusSeriesResponse};

pub const JSON_MIME_TYPE: &str = "application/json";
pub const PROTOBUF_MIME_TYPE: &str =
    "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited";

pub fn encode_query_response(resp: &PrometheusResponse) -> Result<Vec<u8>, String> {
    encode_value(query_response_to_json(resp)?)
}

pub fn decode_query_response(bytes: &[u8]) -> Result<PrometheusResponse, String> {
    let value: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
    query_response_from_json(&value)
}

pub fn encode_labels_response(resp: &PrometheusLabelsResponse) -> Result<Vec<u8>, String> {
    let mut value = Map::new();
    value.insert("status".to_string(), json!(resp.status));
    value.insert("data".to_string(), json!(resp.data));
    insert_optional_string(&mut value, "errorType", &resp.error_type);
    insert_optional_string(&mut value, "error", &resp.error);
    insert_optional_vec(&mut value, "warnings", &resp.warnings);
    insert_optional_vec(&mut value, "infos", &resp.infos);
    encode_value(Value::Object(value))
}

pub fn decode_labels_response(bytes: &[u8]) -> Result<PrometheusLabelsResponse, String> {
    let value: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
    let obj = value.as_object().ok_or("expected JSON object")?;
    Ok(PrometheusLabelsResponse {
        status: string_field(obj, "status"),
        data: obj
            .get("data")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(|value| value.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        error_type: string_field(obj, "errorType"),
        error: string_field(obj, "error"),
        headers: Vec::new(),
        warnings: string_vec(obj, "warnings"),
        infos: string_vec(obj, "infos"),
    })
}

pub fn encode_series_response(resp: &PrometheusSeriesResponse) -> Result<Vec<u8>, String> {
    let mut value = Map::new();
    value.insert("status".to_string(), json!(resp.status));
    value.insert(
        "data".to_string(),
        Value::Array(
            resp.data
                .iter()
                .map(|series| {
                    Value::Object(
                        series
                            .iter()
                            .map(|(name, value)| (name.clone(), json!(value)))
                            .collect(),
                    )
                })
                .collect(),
        ),
    );
    insert_optional_string(&mut value, "errorType", &resp.error_type);
    insert_optional_string(&mut value, "error", &resp.error);
    insert_optional_vec(&mut value, "warnings", &resp.warnings);
    insert_optional_vec(&mut value, "infos", &resp.infos);
    encode_value(Value::Object(value))
}

pub fn decode_series_response(bytes: &[u8]) -> Result<PrometheusSeriesResponse, String> {
    let value: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
    let obj = value.as_object().ok_or("expected JSON object")?;
    let data = obj
        .get("data")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_object)
                .map(|item| {
                    item.iter()
                        .filter_map(|(key, value)| {
                            value.as_str().map(|value| (key.clone(), value.to_string()))
                        })
                        .collect::<HashMap<_, _>>()
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(PrometheusSeriesResponse {
        status: string_field(obj, "status"),
        data,
        error_type: string_field(obj, "errorType"),
        error: string_field(obj, "error"),
        headers: Vec::new(),
        warnings: string_vec(obj, "warnings"),
        infos: string_vec(obj, "infos"),
    })
}

fn encode_value(value: Value) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    write_go_ordered(&mut out, &value, JsonObjectKind::Struct)?;
    out.push(b'\n');
    Ok(out)
}

/// Go encodes the response models as structs (fields in declaration order) and label sets as
/// sorted maps; serde_json's `Map` is always sorted, so struct objects are reordered here.
#[derive(Clone, Copy, PartialEq, Eq)]
enum JsonObjectKind {
    Struct,
    Map,
}

const GO_FIELD_ORDER: &[&str] = &[
    "status",
    "data",
    "errorType",
    "error",
    "warnings",
    "infos",
    "nodeCost",
    "nodeId",
    "samplesRead",
    "resultType",
    "result",
    "metric",
    "value",
    "values",
    "histogram",
    "histograms",
    "count",
    "sum",
    "buckets",
];

fn write_go_ordered(out: &mut Vec<u8>, value: &Value, kind: JsonObjectKind) -> Result<(), String> {
    match value {
        Value::Object(map) => {
            let mut fields: Vec<(&String, &Value)> = map.iter().collect();
            if kind == JsonObjectKind::Struct {
                fields.sort_by_key(|(key, _)| {
                    GO_FIELD_ORDER
                        .iter()
                        .position(|field| field == key)
                        .unwrap_or(GO_FIELD_ORDER.len())
                });
            }
            out.push(b'{');
            for (i, (key, child)) in fields.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut *out, key).map_err(|err| err.to_string())?;
                out.push(b':');
                let child_kind = match (kind, key.as_str(), child) {
                    (JsonObjectKind::Map, _, _) | (_, "metric", _) => JsonObjectKind::Map,
                    (_, "data", Value::Array(_)) => JsonObjectKind::Map,
                    _ => JsonObjectKind::Struct,
                };
                write_go_ordered(out, child, child_kind)?;
            }
            out.push(b'}');
        }
        Value::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_go_ordered(out, item, kind)?;
            }
            out.push(b']');
        }
        other => serde_json::to_writer(&mut *out, other).map_err(|err| err.to_string())?,
    }
    Ok(())
}

fn query_response_to_json(resp: &PrometheusResponse) -> Result<Value, String> {
    let mut value = Map::new();
    value.insert("status".to_string(), json!(resp.status));
    if let Some(data) = &resp.data {
        value.insert("data".to_string(), prometheus_data_to_json(data)?);
    }
    insert_optional_string(&mut value, "errorType", &resp.error_type);
    insert_optional_string(&mut value, "error", &resp.error);
    insert_optional_vec(&mut value, "warnings", &resp.warnings);
    insert_optional_vec(&mut value, "infos", &resp.infos);
    if !resp.node_cost.is_empty() {
        value.insert(
            "nodeCost".to_string(),
            Value::Array(
                resp.node_cost
                    .iter()
                    .map(|cost| json!({"nodeId": cost.node_id, "samplesRead": cost.samples_read}))
                    .collect(),
            ),
        );
    }
    Ok(Value::Object(value))
}

fn query_response_from_json(value: &Value) -> Result<PrometheusResponse, String> {
    let obj = value.as_object().ok_or("expected JSON object")?;
    let data = match obj.get("data") {
        None | Some(Value::Null) => None,
        Some(data) => Some(prometheus_data_from_json(data)?),
    };
    Ok(PrometheusResponse {
        status: string_field(obj, "status"),
        data,
        error_type: string_field(obj, "errorType"),
        error: string_field(obj, "error"),
        headers: Vec::new(),
        warnings: string_vec(obj, "warnings"),
        infos: string_vec(obj, "infos"),
        node_cost: obj
            .get("nodeCost")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_object)
                    .map(|item| NodeQueryCost {
                        node_id: item.get("nodeId").and_then(Value::as_i64).unwrap_or(0),
                        samples_read: item.get("samplesRead").and_then(Value::as_i64).unwrap_or(0),
                    })
                    .collect()
            })
            .unwrap_or_default(),
    })
}

fn prometheus_data_to_json(data: &PrometheusData) -> Result<Value, String> {
    let result = match data.result_type.as_str() {
        "string" => {
            let stream = data.result.first().ok_or("string response has no stream")?;
            let sample = stream
                .samples
                .first()
                .ok_or("string response has no sample")?;
            let label = stream
                .labels
                .iter()
                .find(|label| label.name == "value")
                .ok_or("string response has no value label")?;
            json!([timestamp_json(sample.timestamp_ms), label.value])
        }
        "scalar" => {
            let stream = data.result.first().ok_or("scalar response has no stream")?;
            let sample = stream
                .samples
                .first()
                .ok_or("scalar response has no sample")?;
            json!([
                timestamp_json(sample.timestamp_ms),
                format_float(sample.value)
            ])
        }
        "vector" => Value::Array(
            data.result
                .iter()
                .map(|stream| {
                    let mut item = Map::new();
                    item.insert("metric".to_string(), labels_to_json(&stream.labels));
                    if let Some(sample) = stream.samples.first() {
                        item.insert(
                            "value".to_string(),
                            json!([
                                timestamp_json(sample.timestamp_ms),
                                format_float(sample.value)
                            ]),
                        );
                    } else if let Some(pair) = stream.histograms.first() {
                        item.insert(
                            "histogram".to_string(),
                            json!([
                                timestamp_json(pair.timestamp_ms),
                                histogram_to_json(pair.histogram.as_ref())?
                            ]),
                        );
                    }
                    Ok::<_, String>(Value::Object(item))
                })
                .collect::<Result<Vec<_>, _>>()?,
        ),
        "matrix" => Value::Array(
            data.result
                .iter()
                .map(|stream| {
                    let mut item = Map::new();
                    item.insert("metric".to_string(), labels_to_json(&stream.labels));
                    if !stream.samples.is_empty() {
                        item.insert(
                            "values".to_string(),
                            Value::Array(
                                stream
                                    .samples
                                    .iter()
                                    .map(|sample| {
                                        json!([
                                            timestamp_json(sample.timestamp_ms),
                                            format_float(sample.value)
                                        ])
                                    })
                                    .collect(),
                            ),
                        );
                    }
                    if !stream.histograms.is_empty() {
                        item.insert(
                            "histograms".to_string(),
                            Value::Array(
                                stream
                                    .histograms
                                    .iter()
                                    .map(|pair| {
                                        Ok::<_, String>(json!([
                                            timestamp_json(pair.timestamp_ms),
                                            histogram_to_json(pair.histogram.as_ref())?
                                        ]))
                                    })
                                    .collect::<Result<Vec<_>, _>>()?,
                            ),
                        );
                    }
                    Ok::<_, String>(Value::Object(item))
                })
                .collect::<Result<Vec<_>, _>>()?,
        ),
        other => return Err(format!("can't marshal prometheus result type '{other}'")),
    };
    Ok(json!({"resultType": data.result_type, "result": result}))
}

fn prometheus_data_from_json(value: &Value) -> Result<PrometheusData, String> {
    let obj = value.as_object().ok_or("expected data object")?;
    let result_type = string_field(obj, "resultType");
    let result = match obj.get("result") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => match result_type.as_str() {
            "string" => vec![SampleStream {
                labels: vec![LabelAdapter {
                    name: "value".to_string(),
                    value: items
                        .get(1)
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                }],
                samples: vec![FloatSample {
                    value: 0.0,
                    timestamp_ms: parse_timestamp(items.first())?,
                }],
                histograms: Vec::new(),
            }],
            "scalar" => vec![SampleStream {
                labels: Vec::new(),
                samples: vec![FloatSample {
                    value: items
                        .get(1)
                        .and_then(Value::as_str)
                        .and_then(|value| value.parse::<f64>().ok())
                        .unwrap_or(0.0),
                    timestamp_ms: parse_timestamp(items.first())?,
                }],
                histograms: Vec::new(),
            }],
            "vector" => items
                .iter()
                .map(|item| {
                    let item = item.as_object().ok_or("expected vector sample object")?;
                    if item.get("histogram").is_some_and(|v| !v.is_null()) {
                        return Err("cannot unmarshal native histogram from JSON".to_string());
                    }
                    let labels = json_labels(item.get("metric"));
                    let samples = item
                        .get("value")
                        .and_then(Value::as_array)
                        .map(|pair| {
                            Ok::<Vec<FloatSample>, String>(vec![FloatSample {
                                value: pair
                                    .get(1)
                                    .and_then(Value::as_str)
                                    .and_then(|value| value.parse::<f64>().ok())
                                    .unwrap_or(0.0),
                                timestamp_ms: parse_timestamp(pair.first())?,
                            }])
                        })
                        .transpose()?
                        .unwrap_or_default();
                    Ok(SampleStream {
                        labels,
                        samples,
                        histograms: Vec::new(),
                    })
                })
                .collect::<Result<Vec<_>, String>>()?,
            "matrix" => items
                .iter()
                .map(|item| {
                    let item = item.as_object().ok_or("expected matrix series object")?;
                    if item
                        .get("histograms")
                        .is_some_and(|v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty))
                    {
                        return Err("cannot unmarshal native histogram from JSON".to_string());
                    }
                    let samples = item
                        .get("values")
                        .and_then(Value::as_array)
                        .map(|values| {
                            values
                                .iter()
                                .map(|pair| {
                                    let pair = pair.as_array().ok_or("expected sample pair")?;
                                    Ok(FloatSample {
                                        value: pair
                                            .get(1)
                                            .and_then(Value::as_str)
                                            .and_then(|value| value.parse::<f64>().ok())
                                            .unwrap_or(0.0),
                                        timestamp_ms: parse_timestamp(pair.first())?,
                                    })
                                })
                                .collect::<Result<Vec<_>, String>>()
                        })
                        .transpose()?
                        .unwrap_or_default();
                    Ok(SampleStream {
                        labels: json_labels(item.get("metric")),
                        samples,
                        histograms: Vec::new(),
                    })
                })
                .collect::<Result<Vec<_>, String>>()?,
            other => return Err(format!("unsupported value type {other:?}")),
        },
        Some(_) => return Err("expected result to contain an array".to_string()),
    };
    Ok(PrometheusData {
        result_type,
        result,
    })
}

fn labels_to_json(labels: &[LabelAdapter]) -> Value {
    Value::Object(
        labels
            .iter()
            .map(|label| (label.name.clone(), json!(label.value)))
            .collect(),
    )
}

fn json_labels(value: Option<&Value>) -> Vec<LabelAdapter> {
    let mut labels = value
        .and_then(Value::as_object)
        .map(|labels| {
            labels
                .iter()
                .map(|(name, value)| LabelAdapter {
                    name: name.clone(),
                    value: value.as_str().unwrap_or_default().to_string(),
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    labels.sort_by(|a, b| a.name.cmp(&b.name));
    labels
}

fn histogram_to_json(histogram: Option<&FloatHistogram>) -> Result<Value, String> {
    use mimir_tsdb::chunkenc::{histogram_model, HistogramSpan};

    let h = histogram.ok_or("missing native histogram")?;
    if !histogram_model::is_valid_schema(h.schema) {
        return Err(format!("invalid native histogram schema {}", h.schema));
    }
    let custom = histogram_model::is_custom_buckets_schema(h.schema);
    if custom && (!h.negative_spans.is_empty() || h.zero_count != 0.0) {
        return Err("unexpected negative or zero bucket in custom histogram".to_string());
    }
    let spans = |source: &[mimir_proto::cortexpb::BucketSpan], count: usize| {
        let mut index = 0_i64;
        let mut remaining = count;
        let mut spans = Vec::with_capacity(source.len());
        for (i, span) in source.iter().enumerate() {
            remaining = remaining
                .checked_sub(span.length as usize)
                .ok_or("histogram span exceeds bucket count")?;
            index += i64::from(span.offset);
            // Leave room for the iterator's adjacent-boundary and end-sentinel indices.
            if index <= i64::from(i32::MIN) || ((custom || i != 0) && span.offset < 0) {
                return Err("invalid histogram span offset");
            }
            index += i64::from(span.length);
            if index >= i64::from(i32::MAX) || (custom && index > h.custom_values.len() as i64 + 1)
            {
                return Err("histogram span index out of range");
            }
            spans.push(HistogramSpan {
                offset: span.offset,
                length: span.length,
            });
        }
        if remaining != 0 {
            return Err("histogram bucket count exceeds spans");
        }
        Ok(spans)
    };
    let model = histogram_model::FloatHistogram {
        schema: h.schema,
        zero_count: h.zero_count,
        zero_threshold: h.zero_threshold,
        positive_spans: spans(&h.positive_spans, h.positive_buckets.len())?,
        negative_spans: spans(&h.negative_spans, h.negative_buckets.len())?,
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
        ..Default::default()
    };
    let buckets: Vec<_> = model
        .all_bucket_iter()
        .filter(|b| b.count != 0.0)
        .map(|b| {
            let bounds = match (b.lower_inclusive, b.upper_inclusive) {
                (false, true) => 0,
                (true, false) => 1,
                (false, false) => 2,
                (true, true) => 3,
            };
            json!([
                bounds,
                format_float(b.lower),
                format_float(b.upper),
                format_float(b.count)
            ])
        })
        .collect();
    let mut value = json!({"count": format_float(h.count), "sum": format_float(h.sum)});
    if !buckets.is_empty() {
        value["buckets"] = Value::Array(buckets);
    }
    Ok(value)
}

fn timestamp_json(timestamp_ms: i64) -> Value {
    let negative = timestamp_ms < 0;
    let absolute = timestamp_ms.unsigned_abs();
    let seconds = absolute / 1000;
    let fraction = absolute % 1000;
    let mut formatted = String::new();
    if negative {
        formatted.push('-');
    }
    formatted.push_str(&seconds.to_string());
    if fraction != 0 {
        formatted.push('.');
        if fraction < 100 {
            formatted.push('0');
        }
        if fraction < 10 {
            formatted.push('0');
        }
        formatted.push_str(&fraction.to_string());
    }
    match serde_json::from_str(&formatted) {
        Ok(value) => value,
        Err(_) => Value::from(timestamp_ms as f64 / 1000.0),
    }
}

fn parse_timestamp(value: Option<&Value>) -> Result<i64, String> {
    let seconds = value
        .and_then(Value::as_f64)
        .ok_or("expected numeric timestamp")?;
    Ok((seconds * 1000.0).round() as i64)
}

fn format_float(value: f64) -> String {
    if value == f64::INFINITY {
        return "+Inf".to_string();
    }
    if value == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value != 0.0 && !(1e-6..1e21).contains(&value.abs()) {
        let scientific = format!("{value:e}");
        if let Some((mantissa, exponent)) = scientific.split_once('e') {
            if let Ok(exponent) = exponent.parse::<i32>() {
                return format!("{mantissa}e{exponent:+03}");
            }
        }
    }
    value.to_string()
}

fn string_field(value: &Map<String, Value>, name: &str) -> String {
    value
        .get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn string_vec(value: &Map<String, Value>, name: &str) -> Vec<String> {
    value
        .get(name)
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(|value| value.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn insert_optional_string(value: &mut Map<String, Value>, name: &str, input: &str) {
    if !input.is_empty() {
        value.insert(name.to_string(), json!(input));
    }
}

fn insert_optional_vec(value: &mut Map<String, Value>, name: &str, input: &[String]) {
    if !input.is_empty() {
        value.insert(name.to_string(), json!(input));
    }
}

pub fn merge_series_by_labels(streams: Vec<SampleStream>) -> Vec<SampleStream> {
    let mut merged: HashMap<Vec<u8>, SampleStream> = HashMap::new();
    for mut stream in streams {
        let key = from_label_adapters_to_key_string(&stream.labels);
        let entry = merged.entry(key).or_insert_with(|| SampleStream {
            labels: stream.labels.clone(),
            samples: Vec::new(),
            histograms: Vec::new(),
        });
        if let (Some(existing), Some(incoming)) = (entry.samples.last(), stream.samples.first()) {
            if existing.timestamp_ms == incoming.timestamp_ms {
                stream.samples.remove(0);
            } else if existing.timestamp_ms > incoming.timestamp_ms {
                stream
                    .samples
                    .retain(|sample| sample.timestamp_ms > existing.timestamp_ms);
            }
        }
        if let (Some(existing), Some(incoming)) =
            (entry.histograms.last(), stream.histograms.first())
        {
            if existing.timestamp_ms == incoming.timestamp_ms {
                stream.histograms.remove(0);
            } else if existing.timestamp_ms > incoming.timestamp_ms {
                stream
                    .histograms
                    .retain(|histogram| histogram.timestamp_ms > existing.timestamp_ms);
            }
        }
        entry.samples.extend(stream.samples);
        entry.histograms.extend(stream.histograms);
    }
    let mut result = merged.into_values().collect::<Vec<_>>();
    result.sort_by(|a, b| compare_label_adapters(&a.labels, &b.labels).cmp(&0));
    result
}

pub fn header_json(headers: &[PrometheusHeader]) -> Value {
    json!(headers
        .iter()
        .map(|header| (header.name.clone(), header.values.clone()))
        .collect::<BTreeMap<_, _>>())
}
