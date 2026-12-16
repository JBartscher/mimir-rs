//! Prometheus protobuf response codec.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/codec_protobuf.go.

use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{
    query_response, FloatHistogram, FloatHistogramPair, FloatSample, MatrixData, QueryErrorType,
    QueryResponse, QueryStatus, ScalarData, StringData, VectorData,
};
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};
use prost::encoding::{encode_key, encode_varint, encoded_len_varint, key_len, WireType};
use prost::Message;

pub const PROTOBUF_CONTENT_TYPE: &str = "application/vnd.mimir.queryresponse+protobuf";
pub const LEGACY_PROTOBUF_CONTENT_TYPE: &str =
    "application/x-protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited";

pub fn encode_query_response(resp: &PrometheusResponse) -> Result<Vec<u8>, String> {
    let status = QueryStatus::from_prometheus_string(&resp.status)? as i32;
    let error_type = QueryErrorType::from_prometheus_string(&resp.error_type)? as i32;
    let plan = match &resp.data {
        None => DataPlan::None,
        Some(data) => match data.result_type.as_str() {
            "string" => plan_string_data(&data.result)?,
            "scalar" => plan_scalar_data(&data.result)?,
            "vector" => plan_vector_data(&data.result)?,
            "matrix" => plan_matrix_data(&data.result),
            other => return Err(format!("unknown result type '{other}'")),
        },
    };

    let mut size = 0;
    if status != 0 {
        size += key_len(1) + encoded_len_varint(status as i64 as u64);
    }
    if error_type != 0 {
        size += key_len(2) + encoded_len_varint(error_type as i64 as u64);
    }
    if !resp.error.is_empty() {
        size += str_len(3, &resp.error);
    }
    size += plan.field_len();
    size += resp.warnings.iter().map(|w| str_len(8, w)).sum::<usize>();
    size += resp.infos.iter().map(|w| str_len(9, w)).sum::<usize>();

    let mut buf = Vec::with_capacity(size);
    if status != 0 {
        encode_key(1, WireType::Varint, &mut buf);
        encode_varint(status as i64 as u64, &mut buf);
    }
    if error_type != 0 {
        encode_key(2, WireType::Varint, &mut buf);
        encode_varint(error_type as i64 as u64, &mut buf);
    }
    if !resp.error.is_empty() {
        put_str(3, &resp.error, &mut buf);
    }
    plan.encode(resp.data.as_ref().map(|d| d.result.as_slice()), &mut buf);
    for warning in &resp.warnings {
        put_str(8, warning, &mut buf);
    }
    for info in &resp.infos {
        put_str(9, info, &mut buf);
    }
    debug_assert_eq!(buf.len(), size);
    Ok(buf)
}

/// Validated shape of the response data plus the sizes needed to write it without a second pass.
enum DataPlan<'a> {
    None,
    String { value: &'a str, timestamp_ms: i64 },
    Scalar { value: f64, timestamp_ms: i64 },
    Vector { body_len: usize },
    Matrix { body_len: usize },
}

impl DataPlan<'_> {
    fn field_len(&self) -> usize {
        match self {
            DataPlan::None => 0,
            DataPlan::String {
                value,
                timestamp_ms,
            } => {
                let body = string_data_len(value, *timestamp_ms);
                key_len(4) + encoded_len_varint(body as u64) + body
            }
            DataPlan::Scalar {
                value,
                timestamp_ms,
            } => {
                let body = double_len(1, *value) + int64_len(2, *timestamp_ms);
                key_len(6) + encoded_len_varint(body as u64) + body
            }
            DataPlan::Vector { body_len } => {
                key_len(5) + encoded_len_varint(*body_len as u64) + body_len
            }
            DataPlan::Matrix { body_len } => {
                key_len(7) + encoded_len_varint(*body_len as u64) + body_len
            }
        }
    }

    fn encode(&self, streams: Option<&[SampleStream]>, buf: &mut Vec<u8>) {
        let streams = streams.unwrap_or_default();
        match self {
            DataPlan::None => {}
            DataPlan::String {
                value,
                timestamp_ms,
            } => {
                encode_key(4, WireType::LengthDelimited, buf);
                encode_varint(string_data_len(value, *timestamp_ms) as u64, buf);
                if !value.is_empty() {
                    put_str(1, value, buf);
                }
                put_int64(2, *timestamp_ms, buf);
            }
            DataPlan::Scalar {
                value,
                timestamp_ms,
            } => {
                encode_key(6, WireType::LengthDelimited, buf);
                encode_varint(
                    (double_len(1, *value) + int64_len(2, *timestamp_ms)) as u64,
                    buf,
                );
                put_double(1, *value, buf);
                put_int64(2, *timestamp_ms, buf);
            }
            DataPlan::Vector { body_len } => {
                encode_key(5, WireType::LengthDelimited, buf);
                encode_varint(*body_len as u64, buf);
                for stream in streams.iter().filter(|s| s.samples.len() == 1) {
                    let sample = &stream.samples[0];
                    let body = metric_len(&stream.labels)
                        + double_len(2, sample.value)
                        + int64_len(3, sample.timestamp_ms);
                    encode_key(1, WireType::LengthDelimited, buf);
                    encode_varint(body as u64, buf);
                    put_metric(&stream.labels, buf);
                    put_double(2, sample.value, buf);
                    put_int64(3, sample.timestamp_ms, buf);
                }
                for stream in streams
                    .iter()
                    .filter(|s| s.samples.len() != 1 && s.histograms.len() == 1)
                {
                    let pair = &stream.histograms[0];
                    let body = vector_histogram_len(&stream.labels, pair);
                    encode_key(2, WireType::LengthDelimited, buf);
                    encode_varint(body as u64, buf);
                    put_metric(&stream.labels, buf);
                    if let Some(histogram) = &pair.histogram {
                        prost::encoding::message::encode(2, histogram, buf);
                    }
                    put_int64(3, pair.timestamp_ms, buf);
                }
            }
            DataPlan::Matrix { body_len } => {
                encode_key(7, WireType::LengthDelimited, buf);
                encode_varint(*body_len as u64, buf);
                for stream in streams {
                    encode_key(1, WireType::LengthDelimited, buf);
                    encode_varint(matrix_series_len(stream) as u64, buf);
                    put_metric(&stream.labels, buf);
                    prost::encoding::message::encode_repeated(2, &stream.samples, buf);
                    prost::encoding::message::encode_repeated(3, &stream.histograms, buf);
                }
            }
        }
    }
}

fn str_len(tag: u32, value: &str) -> usize {
    key_len(tag) + encoded_len_varint(value.len() as u64) + value.len()
}

fn put_str(tag: u32, value: &str, buf: &mut Vec<u8>) {
    encode_key(tag, WireType::LengthDelimited, buf);
    encode_varint(value.len() as u64, buf);
    buf.extend_from_slice(value.as_bytes());
}

fn double_len(tag: u32, value: f64) -> usize {
    if value != 0.0 {
        key_len(tag) + 8
    } else {
        0
    }
}

fn put_double(tag: u32, value: f64, buf: &mut Vec<u8>) {
    if value != 0.0 {
        encode_key(tag, WireType::SixtyFourBit, buf);
        buf.extend_from_slice(&value.to_le_bytes());
    }
}

fn int64_len(tag: u32, value: i64) -> usize {
    if value != 0 {
        key_len(tag) + encoded_len_varint(value as u64)
    } else {
        0
    }
}

fn put_int64(tag: u32, value: i64, buf: &mut Vec<u8>) {
    if value != 0 {
        encode_key(tag, WireType::Varint, buf);
        encode_varint(value as u64, buf);
    }
}

fn metric_len(labels: &[LabelAdapter]) -> usize {
    labels
        .iter()
        .map(|label| str_len(1, &label.name) + str_len(1, &label.value))
        .sum()
}

fn put_metric(labels: &[LabelAdapter], buf: &mut Vec<u8>) {
    for label in labels {
        put_str(1, &label.name, buf);
        put_str(1, &label.value, buf);
    }
}

fn string_data_len(value: &str, timestamp_ms: i64) -> usize {
    let value_len = if value.is_empty() {
        0
    } else {
        str_len(1, value)
    };
    value_len + int64_len(2, timestamp_ms)
}

fn vector_histogram_len(labels: &[LabelAdapter], pair: &FloatHistogramPair) -> usize {
    let histogram_len = pair.histogram.as_ref().map_or(0, |histogram| {
        prost::encoding::message::encoded_len(2, histogram)
    });
    metric_len(labels) + histogram_len + int64_len(3, pair.timestamp_ms)
}

fn matrix_series_len(stream: &SampleStream) -> usize {
    metric_len(&stream.labels)
        + prost::encoding::message::encoded_len_repeated(2, &stream.samples)
        + prost::encoding::message::encoded_len_repeated(3, &stream.histograms)
}

fn plan_string_data(streams: &[SampleStream]) -> Result<DataPlan<'_>, String> {
    if streams.len() != 1 {
        return Err(format!(
            "expected string response to contain exactly one stream, but it has {}",
            streams.len()
        ));
    }
    let stream = &streams[0];
    if stream.samples.len() != 1 {
        return Err(format!(
            "expected string response stream to contain exactly one sample, but it has {}",
            stream.samples.len()
        ));
    }
    if stream.labels.len() != 1 {
        return Err(format!(
            "expected string response stream to contain exactly one label, but it has {}",
            stream.labels.len()
        ));
    }
    let label = &stream.labels[0];
    if label.name != "value" {
        return Err(format!(
            "expected string response stream label to have name 'value', but it has name '{}'",
            label.name
        ));
    }
    Ok(DataPlan::String {
        value: &label.value,
        timestamp_ms: stream.samples[0].timestamp_ms,
    })
}

fn plan_scalar_data(streams: &[SampleStream]) -> Result<DataPlan<'_>, String> {
    if streams.len() != 1 {
        return Err(format!(
            "expected scalar response to contain exactly one stream, but it has {}",
            streams.len()
        ));
    }
    let stream = &streams[0];
    if stream.samples.len() != 1 {
        return Err(format!(
            "expected scalar response stream to contain exactly one sample, but it has {}",
            stream.samples.len()
        ));
    }
    Ok(DataPlan::Scalar {
        value: stream.samples[0].value,
        timestamp_ms: stream.samples[0].timestamp_ms,
    })
}

fn plan_vector_data(streams: &[SampleStream]) -> Result<DataPlan<'static>, String> {
    let mut samples_len = 0;
    let mut histograms_len = 0;
    for stream in streams {
        if stream.samples.len() == 1 {
            let sample = &stream.samples[0];
            let body = metric_len(&stream.labels)
                + double_len(2, sample.value)
                + int64_len(3, sample.timestamp_ms);
            samples_len += key_len(1) + encoded_len_varint(body as u64) + body;
        } else if stream.histograms.len() == 1 {
            let body = vector_histogram_len(&stream.labels, &stream.histograms[0]);
            histograms_len += key_len(2) + encoded_len_varint(body as u64) + body;
        } else {
            return Err(format!(
                "expected vector response series to contain exactly one float sample or one histogram, but it contains {} float sample(s) and {} histogram(s)",
                stream.samples.len(),
                stream.histograms.len()
            ));
        }
    }
    Ok(DataPlan::Vector {
        body_len: samples_len + histograms_len,
    })
}

fn plan_matrix_data(streams: &[SampleStream]) -> DataPlan<'static> {
    let body_len = streams
        .iter()
        .map(|stream| {
            let body = matrix_series_len(stream);
            key_len(1) + encoded_len_varint(body as u64) + body
        })
        .sum();
    DataPlan::Matrix { body_len }
}

pub fn decode_query_response(bytes: &[u8]) -> Result<PrometheusResponse, String> {
    let response = QueryResponse::decode(bytes).map_err(|err| err.to_string())?;
    let status_enum = QueryStatus::try_from(response.status).map_err(|_| {
        format!(
            "unknown QueryErrorType value: {} ({})",
            response.status, response.status
        )
    })?;
    let status = match status_enum {
        QueryStatus::Success => "success",
        QueryStatus::Error => "error",
    };
    let error_type = QueryErrorType::try_from(response.error_type)
        .map_err(|_| {
            format!(
                "unknown QueryErrorType value: {} ({})",
                response.error_type, response.error_type
            )
        })?
        .to_prometheus_string()?
        .to_string();
    let data = match response.data {
        None if response.status != QueryStatus::Success as i32 => None,
        None => return Err("received unexpected nil query response data".to_string()),
        Some(query_response::Data::String(data)) => Some(decode_string_data(data)),
        Some(query_response::Data::Scalar(data)) => Some(decode_scalar_data(data)),
        Some(query_response::Data::Vector(data)) => Some(decode_vector_data(data)?),
        Some(query_response::Data::Matrix(data)) => Some(decode_matrix_data(data)?),
    };
    Ok(PrometheusResponse {
        status: status.to_string(),
        data,
        error_type,
        error: response.error,
        headers: Vec::new(),
        warnings: response.warnings,
        infos: response.infos,
        node_cost: Vec::new(),
    })
}

fn decode_string_data(data: StringData) -> PrometheusData {
    PrometheusData {
        result_type: "string".to_string(),
        result: vec![SampleStream {
            labels: vec![LabelAdapter {
                name: "value".to_string(),
                value: data.value,
            }],
            samples: vec![FloatSample {
                value: 0.0,
                timestamp_ms: data.timestamp_ms,
            }],
            histograms: Vec::new(),
        }],
    }
}

fn decode_scalar_data(data: ScalarData) -> PrometheusData {
    PrometheusData {
        result_type: "scalar".to_string(),
        result: vec![SampleStream {
            labels: Vec::new(),
            samples: vec![FloatSample {
                value: data.value,
                timestamp_ms: data.timestamp_ms,
            }],
            histograms: Vec::new(),
        }],
    }
}

fn decode_vector_data(data: VectorData) -> Result<PrometheusData, String> {
    let mut result = Vec::with_capacity(data.samples.len() + data.histograms.len());
    for sample in data.samples {
        result.push(SampleStream {
            labels: labels_from_string_array(sample.metric)?,
            samples: vec![FloatSample {
                value: sample.value,
                timestamp_ms: sample.timestamp_ms,
            }],
            histograms: Vec::new(),
        });
    }
    for sample in data.histograms {
        result.push(SampleStream {
            labels: labels_from_string_array(sample.metric)?,
            samples: Vec::new(),
            histograms: vec![FloatHistogramPair {
                histogram: sample.histogram,
                timestamp_ms: sample.timestamp_ms,
            }],
        });
    }
    Ok(PrometheusData {
        result_type: "vector".to_string(),
        result,
    })
}

fn decode_matrix_data(data: MatrixData) -> Result<PrometheusData, String> {
    let mut result = Vec::with_capacity(data.series.len());
    for series in data.series {
        result.push(SampleStream {
            labels: labels_from_string_array(series.metric)?,
            samples: series.samples,
            histograms: series.histograms,
        });
    }
    Ok(PrometheusData {
        result_type: "matrix".to_string(),
        result,
    })
}

fn labels_from_string_array(values: Vec<String>) -> Result<Vec<LabelAdapter>, String> {
    if !values.len().is_multiple_of(2) {
        return Err(format!(
            "metric is malformed: expected even number of symbols, but got {}",
            values.len()
        ));
    }
    let mut labels = Vec::with_capacity(values.len() / 2);
    let mut values = values.into_iter();
    while let (Some(name), Some(value)) = (values.next(), values.next()) {
        labels.push(LabelAdapter { name, value });
    }
    Ok(labels)
}

pub fn float_histogram(count: f64, sum: f64) -> FloatHistogram {
    FloatHistogram {
        count,
        sum,
        ..FloatHistogram::default()
    }
}

pub fn query_status_name(status: i32) -> Option<&'static str> {
    match status {
        0 => Some("error"),
        1 => Some("success"),
        _ => None,
    }
}

#[cfg(test)]
#[allow(dead_code)]
mod legacy {
    use mimir_proto::compat::LabelAdapter;
    use mimir_proto::cortexpb::{
        query_response, MatrixData, MatrixSeries, QueryErrorType, QueryResponse, QueryStatus,
        ScalarData, StringData, VectorData, VectorHistogram, VectorSample,
    };
    use mimir_proto::queryrangepb::{PrometheusResponse, SampleStream};
    use prost::Message;

    pub fn encode_query_response(resp: &PrometheusResponse) -> Result<Vec<u8>, String> {
        let status = QueryStatus::from_prometheus_string(&resp.status)? as i32;
        let error_type = QueryErrorType::from_prometheus_string(&resp.error_type)? as i32;
        let data = match &resp.data {
            None => None,
            Some(data) => Some(match data.result_type.as_str() {
                "string" => query_response::Data::String(encode_string_data(&data.result)?),
                "scalar" => query_response::Data::Scalar(encode_scalar_data(&data.result)?),
                "vector" => query_response::Data::Vector(encode_vector_data(&data.result)?),
                "matrix" => query_response::Data::Matrix(encode_matrix_data(&data.result)),
                other => return Err(format!("unknown result type '{other}'")),
            }),
        };
        let response = QueryResponse {
            status,
            error_type,
            error: resp.error.clone(),
            warnings: resp.warnings.clone(),
            infos: resp.infos.clone(),
            data,
        };
        Ok(response.encode_to_vec())
    }

    fn encode_string_data(streams: &[SampleStream]) -> Result<StringData, String> {
        if streams.len() != 1 {
            return Err(format!(
                "expected string response to contain exactly one stream, but it has {}",
                streams.len()
            ));
        }
        let stream = &streams[0];
        if stream.samples.len() != 1 {
            return Err(format!(
                "expected string response stream to contain exactly one sample, but it has {}",
                stream.samples.len()
            ));
        }
        if stream.labels.len() != 1 {
            return Err(format!(
                "expected string response stream to contain exactly one label, but it has {}",
                stream.labels.len()
            ));
        }
        let label = &stream.labels[0];
        if label.name != "value" {
            return Err(format!(
                "expected string response stream label to have name 'value', but it has name '{}'",
                label.name
            ));
        }
        Ok(StringData {
            value: label.value.clone(),
            timestamp_ms: stream.samples[0].timestamp_ms,
        })
    }

    fn encode_scalar_data(streams: &[SampleStream]) -> Result<ScalarData, String> {
        if streams.len() != 1 {
            return Err(format!(
                "expected scalar response to contain exactly one stream, but it has {}",
                streams.len()
            ));
        }
        let stream = &streams[0];
        if stream.samples.len() != 1 {
            return Err(format!(
                "expected scalar response stream to contain exactly one sample, but it has {}",
                stream.samples.len()
            ));
        }
        Ok(ScalarData {
            value: stream.samples[0].value,
            timestamp_ms: stream.samples[0].timestamp_ms,
        })
    }

    fn encode_vector_data(streams: &[SampleStream]) -> Result<VectorData, String> {
        let mut samples = Vec::new();
        let mut histograms = Vec::new();
        for stream in streams {
            let metric = labels_to_string_array(&stream.labels);
            if stream.samples.len() == 1 {
                samples.push(VectorSample {
                    metric,
                    value: stream.samples[0].value,
                    timestamp_ms: stream.samples[0].timestamp_ms,
                });
            } else if stream.histograms.len() == 1 {
                histograms.push(VectorHistogram {
                    metric,
                    histogram: stream.histograms[0].histogram.clone(),
                    timestamp_ms: stream.histograms[0].timestamp_ms,
                });
            } else {
                return Err(format!(
                "expected vector response series to contain exactly one float sample or one histogram, but it contains {} float sample(s) and {} histogram(s)",
                stream.samples.len(),
                stream.histograms.len()
            ));
            }
        }
        Ok(VectorData {
            samples,
            histograms,
        })
    }

    fn encode_matrix_data(streams: &[SampleStream]) -> MatrixData {
        MatrixData {
            series: streams
                .iter()
                .map(|stream| MatrixSeries {
                    metric: labels_to_string_array(&stream.labels),
                    samples: stream.samples.clone(),
                    histograms: stream.histograms.clone(),
                })
                .collect(),
        }
    }

    fn labels_to_string_array(labels: &[LabelAdapter]) -> Vec<String> {
        let mut values = Vec::with_capacity(labels.len() * 2);
        for label in labels {
            values.push(label.name.clone());
            values.push(label.value.clone());
        }
        values
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_proto::cortexpb::BucketSpan;

    fn stream(
        labels: &[(&str, &str)],
        samples: &[(i64, f64)],
        histograms: Vec<FloatHistogramPair>,
    ) -> SampleStream {
        SampleStream {
            labels: labels
                .iter()
                .map(|(name, value)| LabelAdapter {
                    name: name.to_string(),
                    value: value.to_string(),
                })
                .collect(),
            samples: samples
                .iter()
                .map(|(timestamp_ms, value)| FloatSample {
                    value: *value,
                    timestamp_ms: *timestamp_ms,
                })
                .collect(),
            histograms,
        }
    }

    fn response(result_type: &str, result: Vec<SampleStream>) -> PrometheusResponse {
        PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: result_type.to_string(),
                result,
            }),
            ..Default::default()
        }
    }

    fn histogram_pair(timestamp_ms: i64) -> FloatHistogramPair {
        FloatHistogramPair {
            histogram: Some(FloatHistogram {
                count: 12.5,
                sum: 33.25,
                schema: 0,
                zero_threshold: 0.001,
                zero_count: 2.0,
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 2,
                }],
                positive_buckets: vec![1.0, 3.5],
                ..Default::default()
            }),
            timestamp_ms,
        }
    }

    fn fixtures() -> Vec<PrometheusResponse> {
        let mut extras = response(
            "matrix",
            vec![stream(&[("a", "1")], &[(1000, 1.5)], Vec::new())],
        );
        extras.error = "something went wrong".to_string();
        extras.warnings = vec!["w1".to_string(), String::new(), "w3".to_string()];
        extras.infos = vec!["i".to_string()];
        let mut failed = PrometheusResponse {
            status: "error".to_string(),
            error_type: "execution".to_string(),
            error: "boom".to_string(),
            ..Default::default()
        };
        failed.warnings = vec!["w".to_string()];
        let mut timeout = failed.clone();
        timeout.error_type = "timeout".to_string();
        vec![
            response(
                "scalar",
                vec![stream(&[], &[(1_700_000_000_123, 2.5)], Vec::new())],
            ),
            response("scalar", vec![stream(&[], &[(0, 0.0)], Vec::new())]),
            response("scalar", vec![stream(&[], &[(-5, -0.0)], Vec::new())]),
            response(
                "string",
                vec![stream(&[("value", "héllo")], &[(1500, 0.0)], Vec::new())],
            ),
            response(
                "string",
                vec![stream(&[("value", "")], &[(0, 0.0)], Vec::new())],
            ),
            response(
                "vector",
                vec![
                    stream(&[("a", "1"), ("b", "")], &[(1000, 1.0)], Vec::new()),
                    stream(&[], &[(0, 0.0)], Vec::new()),
                    stream(&[("h", "x")], &[], vec![histogram_pair(7)]),
                    stream(&[("a", "2")], &[(-3, f64::NAN)], Vec::new()),
                    stream(&[("h", "y")], &[], vec![histogram_pair(0)]),
                ],
            ),
            response("vector", Vec::new()),
            response(
                "matrix",
                vec![
                    stream(
                        &[("a", "1"), ("b", "2")],
                        &[(1000, 1.0), (2000, 0.0), (3000, f64::INFINITY)],
                        vec![histogram_pair(4000), histogram_pair(5000)],
                    ),
                    stream(&[], &[], Vec::new()),
                    stream(&[("x", "y")], &[(0, 0.0)], Vec::new()),
                ],
            ),
            response("matrix", Vec::new()),
            extras,
            failed,
            timeout,
            PrometheusResponse {
                status: "success".to_string(),
                ..Default::default()
            },
        ]
    }

    #[test]
    fn encode_matches_prost_encode_to_vec() {
        for resp in fixtures() {
            let new = encode_query_response(&resp);
            let old = legacy::encode_query_response(&resp);
            assert_eq!(new, old, "{resp:?}");
            if let Ok(bytes) = new {
                let decoded = QueryResponse::decode(bytes.as_slice()).unwrap();
                assert_eq!(decoded.encode_to_vec(), bytes);
            }
        }
    }

    #[test]
    fn encode_errors_match_legacy() {
        let one_sample = || stream(&[("value", "v")], &[(1, 1.0)], Vec::new());
        let mut invalid_status = response("scalar", vec![stream(&[], &[(1, 1.0)], Vec::new())]);
        invalid_status.status = "weird".to_string();
        let mut invalid_error = response("scalar", vec![stream(&[], &[(1, 1.0)], Vec::new())]);
        invalid_error.error_type = "weird".to_string();
        let cases = vec![
            invalid_status,
            invalid_error,
            response("bogus", Vec::new()),
            response("string", Vec::new()),
            response("string", vec![one_sample(), one_sample()]),
            response("string", vec![stream(&[("value", "v")], &[], Vec::new())]),
            response("string", vec![stream(&[], &[(1, 1.0)], Vec::new())]),
            response(
                "string",
                vec![stream(&[("other", "v")], &[(1, 1.0)], Vec::new())],
            ),
            response("scalar", Vec::new()),
            response("scalar", vec![stream(&[], &[], Vec::new())]),
            response(
                "scalar",
                vec![stream(&[], &[(1, 1.0), (2, 2.0)], Vec::new())],
            ),
            response("vector", vec![stream(&[("a", "b")], &[], Vec::new())]),
            response(
                "vector",
                vec![stream(&[("a", "b")], &[(1, 1.0), (2, 2.0)], Vec::new())],
            ),
            response(
                "vector",
                vec![stream(
                    &[("a", "b")],
                    &[],
                    vec![histogram_pair(1), histogram_pair(2)],
                )],
            ),
        ];
        for resp in cases {
            let new = encode_query_response(&resp);
            assert!(new.is_err(), "{resp:?}");
            assert_eq!(new, legacy::encode_query_response(&resp));
        }
    }

    #[test]
    fn decode_round_trips_encoded_responses() {
        for resp in fixtures() {
            let Ok(bytes) = encode_query_response(&resp) else {
                continue;
            };
            if resp.data.is_none() && resp.status == "success" {
                assert_eq!(
                    decode_query_response(&bytes),
                    Err("received unexpected nil query response data".to_string())
                );
                continue;
            }
            let decoded = decode_query_response(&bytes).unwrap();
            assert_eq!(encode_query_response(&decoded).unwrap(), bytes, "{resp:?}");
        }
    }

    #[test]
    fn labels_from_string_array_moves_strings() {
        let labels = labels_from_string_array(vec![
            "a".to_string(),
            "1".to_string(),
            "b".to_string(),
            "2".to_string(),
        ])
        .unwrap();
        assert_eq!(labels.len(), 2);
        assert_eq!(
            (labels[1].name.as_str(), labels[1].value.as_str()),
            ("b", "2")
        );
        assert!(labels_from_string_array(Vec::new()).unwrap().is_empty());
        assert_eq!(
            labels_from_string_array(vec!["a".to_string()]),
            Err("metric is malformed: expected even number of symbols, but got 1".to_string())
        );
    }
}
