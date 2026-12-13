// Message builders from github.com/grafana/mimir/pkg/frontend/v2/remoteexec_test.go
// (newStringMessage, newSeriesMetadata, newEvaluationCompleted, ...), shared by the tests that
// `include!` this file.

#[allow(dead_code)]
mod remoteexec {
    #[allow(unused_imports)]
    pub use mimir_frontend::v2::remoteexec::*;

    use std::collections::HashMap;

    use mimir_proto::compat::{PromFPoint, PromHPoint, PromLabels};
    use mimir_proto::cortexpb::QueryErrorType;
    use mimir_proto::frontendv2pb::query_result_stream_request::Data;
    use mimir_proto::frontendv2pb::QueryResultStreamRequest;
    use mimir_proto::querierpb::evaluate_query_response::Message as ResponseMessage;
    use mimir_proto::querierpb::{
        self, Annotations, EvaluateQueryResponse, EvaluateQueryResponseEvaluationCompleted,
    };
    use mimir_proto::statspb::Stats;
    use mimir_proto::streamingpromqlpb::types::EncodedOperatorEvaluationStats;

    pub fn new_evaluation_completed(
        samples_processed: u64,
        warnings: Vec<String>,
        infos: Vec<String>,
    ) -> QueryResultStreamRequest {
        QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::EvaluationCompleted(
                    EvaluateQueryResponseEvaluationCompleted {
                        annotations: Annotations { warnings, infos },
                        stats: Stats {
                            samples_processed,
                            ..Stats::default()
                        },
                        per_node_stats: HashMap::new(),
                        per_node_annotations: HashMap::new(),
                    },
                )),
            })),
        }
    }

    pub fn new_evaluation_completed_with_per_node_stats(
        samples_processed: u64,
        warnings: Vec<String>,
        infos: Vec<String>,
        per_node_stats: HashMap<i64, EncodedOperatorEvaluationStats>,
    ) -> QueryResultStreamRequest {
        let mut request = new_evaluation_completed(samples_processed, warnings, infos);
        if let Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
            message: Some(ResponseMessage::EvaluationCompleted(completion)),
        })) = &mut request.data
        {
            completion.per_node_stats = per_node_stats;
        }
        request
    }

    pub fn new_evaluation_completed_with_per_node_annotations(
        samples_processed: u64,
        per_node_annotations: HashMap<i64, Annotations>,
    ) -> QueryResultStreamRequest {
        let mut request = new_evaluation_completed(samples_processed, Vec::new(), Vec::new());
        if let Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
            message: Some(ResponseMessage::EvaluationCompleted(completion)),
        })) = &mut request.data
        {
            completion.per_node_annotations = per_node_annotations;
        }
        request
    }

    pub fn new_scalar_value(
        node_index: i64,
        samples: &[mimir_proto::cortexpb::FloatSample],
    ) -> QueryResultStreamRequest {
        QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::ScalarValue(
                    querierpb::EvaluateQueryResponseScalarValue {
                        node_index,
                        values: samples.to_vec(),
                    },
                )),
            })),
        }
    }

    pub fn new_string_message(value: &str) -> QueryResultStreamRequest {
        QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::StringValue(
                    querierpb::EvaluateQueryResponseStringValue {
                        node_index: 0,
                        value: value.to_string(),
                    },
                )),
            })),
        }
    }

    pub fn new_error_message(
        error_type: QueryErrorType,
        message: &str,
    ) -> QueryResultStreamRequest {
        QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::Error(querierpb::Error {
                r#type: error_type as i32,
                message: message.to_string(),
            })),
        }
    }

    pub fn new_series_metadata(
        node_index: i64,
        drop_name: bool,
        labels: &[PromLabels],
    ) -> QueryResultStreamRequest {
        new_series_metadata_batch(node_index, drop_name, labels.len() as i64, labels)
    }

    pub fn new_series_metadata_batch(
        node_index: i64,
        drop_name: bool,
        total_series_count: i64,
        labels: &[PromLabels],
    ) -> QueryResultStreamRequest {
        QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::SeriesMetadata(
                    querierpb::EvaluateQueryResponseSeriesMetadata {
                        node_index,
                        series: labels
                            .iter()
                            .map(|labels| querierpb::SeriesMetadata {
                                labels: mimir_proto::compat::from_labels_to_label_adapters(labels),
                                drop_name,
                            })
                            .collect(),
                        total_series_count_for_node: total_series_count,
                    },
                )),
            })),
        }
    }

    pub fn new_instant_vector_series_data(
        node_index: i64,
        floats: &[PromFPoint],
        histograms: &[PromHPoint],
    ) -> QueryResultStreamRequest {
        new_batched_instant_vector_series_data(
            node_index,
            &[querierpb::InstantVectorSeriesData {
                floats: mimir_proto::compat::from_fpoints_to_float_samples(floats),
                histograms: mimir_proto::compat::from_hpoints_to_histograms(histograms),
            }],
        )
    }

    pub fn new_batched_instant_vector_series_data(
        node_index: i64,
        series: &[querierpb::InstantVectorSeriesData],
    ) -> QueryResultStreamRequest {
        QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::InstantVectorSeriesData(
                    querierpb::EvaluateQueryResponseInstantVectorSeriesData {
                        node_index,
                        series: series.to_vec(),
                    },
                )),
            })),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_range_vector_step_data(
        node_index: i64,
        series_index: i64,
        step_t: i64,
        range_start: i64,
        range_end: i64,
        floats: &[PromFPoint],
        histograms: &[PromHPoint],
    ) -> QueryResultStreamRequest {
        QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::RangeVectorStepData(
                    querierpb::EvaluateQueryResponseRangeVectorStepData {
                        node_index,
                        series_index,
                        step_t,
                        range_start,
                        range_end,
                        floats: mimir_proto::compat::from_fpoints_to_float_samples(floats),
                        histograms: mimir_proto::compat::from_hpoints_to_histograms(histograms),
                    },
                )),
            })),
        }
    }

    pub fn generate_fpoints(base_t: i64, count: usize, offset: f64) -> Vec<PromFPoint> {
        (0..count)
            .map(|index| PromFPoint {
                t: base_t + index as i64 * 1000,
                f: offset + index as f64,
            })
            .collect()
    }

    pub fn generate_hpoints(base_t: i64, count: usize, offset: f64) -> Vec<PromHPoint> {
        (0..count)
            .map(|index| PromHPoint {
                t: base_t + index as i64 * 1000,
                h: mimir_proto::compat::PromFloatHistogram {
                    sum: offset + index as f64,
                    ..Default::default()
                },
            })
            .collect()
    }
}
