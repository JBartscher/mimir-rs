//! Prometheus protobuf response codec.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/codec_protobuf.go.

use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{
    query_response, FloatHistogram, FloatHistogramPair, FloatSample, MatrixData, MatrixSeries,
    QueryErrorType, QueryResponse, QueryStatus, ScalarData, StringData, VectorData,
    VectorHistogram, VectorSample,
};
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};
use prost::Message;

pub const PROTOBUF_CONTENT_TYPE: &str = "application/vnd.mimir.queryresponse+protobuf";
pub const LEGACY_PROTOBUF_CONTENT_TYPE: &str =
    "application/x-protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited";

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
            labels: labels_from_string_array(&sample.metric)?,
            samples: vec![FloatSample {
                value: sample.value,
                timestamp_ms: sample.timestamp_ms,
            }],
            histograms: Vec::new(),
        });
    }
    for sample in data.histograms {
        result.push(SampleStream {
            labels: labels_from_string_array(&sample.metric)?,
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
            labels: labels_from_string_array(&series.metric)?,
            samples: series.samples,
            histograms: series.histograms,
        });
    }
    Ok(PrometheusData {
        result_type: "matrix".to_string(),
        result,
    })
}

fn labels_to_string_array(labels: &[LabelAdapter]) -> Vec<String> {
    let mut values = Vec::with_capacity(labels.len() * 2);
    for label in labels {
        values.push(label.name.clone());
        values.push(label.value.clone());
    }
    values
}

fn labels_from_string_array(values: &[String]) -> Result<Vec<LabelAdapter>, String> {
    if !values.len().is_multiple_of(2) {
        return Err(format!(
            "metric is malformed: expected even number of symbols, but got {}",
            values.len()
        ));
    }
    Ok(values
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| LabelAdapter {
            name: pair[0].clone(),
            value: pair[1].clone(),
        })
        .collect())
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
