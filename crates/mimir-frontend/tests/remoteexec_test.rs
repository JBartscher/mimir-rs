//! Ported from github.com/grafana/mimir/pkg/frontend/v2/remoteexec_test.go (evaluator, response,
//! eager loading and buffer tests).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_frontend::v2::frontend::{ApiError, ApiErrorKind, Config, FrontendError, RequestContext};
use mimir_frontend::v2::queue_reservation::{
    context_with_reservation_scope, QueueReservationScope,
};
use mimir_frontend::v2::remoteexec::{
    decode_evaluation_completed_message, BufferedMessage, EagerLoadingResponseStream,
    ProtobufFrontend, RemoteExecutionGroupEvaluator, RemoteExecutionQueryContext, ResponseStream,
    ResponseStreamBuffer, ERR_REQUEST_ALREADY_SENT,
};
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{FloatHistogram as PbFloatHistogram, FloatHistogramPair, FloatSample};
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::querierpb::evaluate_query_response::Message;
use mimir_proto::querierpb::{self, EvaluateQueryRequest, EvaluateQueryResponse};
use mimir_proto::statspb::{SafeStats, Stats};
use mimir_proto::streamingpromqlpb::types::{EncodedOperatorEvaluationStats, EncodedSubsetStats};
use mimir_streamingpromql::optimize::plan::remoteexec::{
    GroupEvaluator, InstantVectorRemoteExecutionResponse, RangeVectorRemoteExecutionResponse,
    RemoteExecutionResponse, ScalarRemoteExecutionResponse,
};
use mimir_streamingpromql::planning::core::{NumberLiteral, VectorSelector};
use mimir_streamingpromql::planning::{
    Node, NodeType, QueriedTimeRange, QueryParameters, QueryPlanVersion,
};
use mimir_streamingpromql::types::{
    FPoint, HPoint, Labels, OperatorEvaluationStats, QueryTimeRange, SeriesMetadata,
};
use mimir_streamingpromql::ValueType;
use parking_lot::Mutex;
use prost::Message as _;

type MockResponse = Result<QueryResultStreamRequest, FrontendError>;

#[derive(Default)]
struct MockResponseStream {
    release: Option<Arc<tokio::sync::Semaphore>>,
    responses: Mutex<VecDeque<MockResponse>>,
    closed: AtomicBool,
}

impl MockResponseStream {
    fn new(responses: Vec<MockResponse>) -> Arc<Self> {
        Arc::new(Self {
            release: None,
            responses: Mutex::new(responses.into()),
            closed: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl ResponseStream for MockResponseStream {
    async fn next(&self, _ctx: &RequestContext) -> Result<QueryResultStreamRequest, FrontendError> {
        if let Some(release) = &self.release {
            let _ = release.acquire().await;
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(FrontendError::message("mock response stream is closed"));
        }
        self.responses
            .lock()
            .pop_front()
            .unwrap_or_else(|| Err(FrontendError::message("exhausted mock response stream")))
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

#[derive(Default)]
struct MockFrontend {
    stream: Option<Arc<MockResponseStream>>,
    request_count: AtomicUsize,
    request: Mutex<Option<EvaluateQueryRequest>>,
    min_max_t: Mutex<Option<(SystemTime, SystemTime)>>,
}

#[async_trait]
impl ProtobufFrontend for MockFrontend {
    async fn do_protobuf_request(
        &self,
        _ctx: &RequestContext,
        request: EvaluateQueryRequest,
        min_t: SystemTime,
        max_t: SystemTime,
    ) -> Result<Arc<dyn ResponseStream>, FrontendError> {
        self.request_count.fetch_add(1, Ordering::SeqCst);
        *self.request.lock() = Some(request);
        *self.min_max_t.lock() = Some((min_t, max_t));
        Ok(self
            .stream
            .clone()
            .map(|s| s as Arc<dyn ResponseStream>)
            .unwrap_or_else(|| MockResponseStream::new(Vec::new())))
    }
}

struct Fixture {
    runtime: tokio::runtime::Runtime,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            runtime: tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap(),
            tracker: Arc::new(MemoryConsumptionTracker::unlimited()),
        }
    }

    fn group(
        &self,
        frontend: Arc<MockFrontend>,
        cfg: Config,
        eager_load: bool,
        ctx: Option<RequestContext>,
    ) -> RemoteExecutionGroupEvaluator {
        let query_context = ctx.map(|request| {
            Arc::new(RemoteExecutionQueryContext::new(
                request,
                Default::default(),
                Default::default(),
                None,
            )) as mimir_streamingpromql::planning::QueryContext
        });
        RemoteExecutionGroupEvaluator::new(
            frontend,
            cfg,
            eager_load,
            QueryParameters::default(),
            Arc::clone(&self.tracker),
            query_context,
            self.runtime.handle().clone(),
        )
    }

    fn current(&self) -> u64 {
        self.tracker.current_estimated_memory_consumption_bytes()
    }
}

fn frontend_with(stream: &Arc<MockResponseStream>) -> Arc<MockFrontend> {
    Arc::new(MockFrontend {
        stream: Some(Arc::clone(stream)),
        ..MockFrontend::default()
    })
}

fn dummy_node() -> Box<dyn Node> {
    Box::new(NumberLiteral::default())
}

fn instant() -> QueryTimeRange {
    QueryTimeRange::new_instant(1_700_000_000_000)
}

fn eval_response(message: Message) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id: 0,
        data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
            message: Some(message),
        })),
    }
}

fn new_scalar_value(samples: &[(i64, f64)]) -> QueryResultStreamRequest {
    eval_response(Message::ScalarValue(
        querierpb::EvaluateQueryResponseScalarValue {
            node_index: 0,
            values: samples
                .iter()
                .map(|(t, v)| FloatSample {
                    timestamp_ms: *t,
                    value: *v,
                })
                .collect(),
        },
    ))
}

fn new_string_message(value: &str) -> QueryResultStreamRequest {
    eval_response(Message::StringValue(
        querierpb::EvaluateQueryResponseStringValue {
            node_index: 0,
            value: value.to_string(),
        },
    ))
}

fn label_adapters(pairs: &[(&str, &str)]) -> Vec<LabelAdapter> {
    pairs
        .iter()
        .map(|(name, value)| LabelAdapter {
            name: name.to_string(),
            value: value.to_string(),
        })
        .collect()
}

fn new_series_metadata_batch(
    node_index: i64,
    drop_name: bool,
    total: i64,
    series: &[&str],
) -> QueryResultStreamRequest {
    eval_response(Message::SeriesMetadata(
        querierpb::EvaluateQueryResponseSeriesMetadata {
            node_index,
            series: series
                .iter()
                .map(|value| querierpb::SeriesMetadata {
                    labels: label_adapters(&[("series", value)]),
                    drop_name,
                })
                .collect(),
            total_series_count_for_node: total,
        },
    ))
}

fn new_series_metadata(
    node_index: i64,
    drop_name: bool,
    series: &[&str],
) -> QueryResultStreamRequest {
    new_series_metadata_batch(node_index, drop_name, 0, series)
}

fn pb_floats(points: &[FPoint]) -> Vec<FloatSample> {
    points
        .iter()
        .map(|p| FloatSample {
            timestamp_ms: p.t,
            value: p.f,
        })
        .collect()
}

fn pb_histograms(points: &[HPoint]) -> Vec<FloatHistogramPair> {
    points
        .iter()
        .map(|p| FloatHistogramPair {
            timestamp_ms: p.t,
            histogram: Some(PbFloatHistogram {
                count: p.h.as_ref().map(|h| h.count).unwrap_or_default(),
                ..PbFloatHistogram::default()
            }),
        })
        .collect()
}

fn series_data(floats: &[FPoint], histograms: &[HPoint]) -> querierpb::InstantVectorSeriesData {
    querierpb::InstantVectorSeriesData {
        floats: pb_floats(floats),
        histograms: pb_histograms(histograms),
    }
}

fn new_batched_instant_vector_series_data(
    node_index: i64,
    series: Vec<querierpb::InstantVectorSeriesData>,
) -> QueryResultStreamRequest {
    eval_response(Message::InstantVectorSeriesData(
        querierpb::EvaluateQueryResponseInstantVectorSeriesData { node_index, series },
    ))
}

fn new_instant_vector_series_data(
    node_index: i64,
    floats: &[FPoint],
    histograms: &[HPoint],
) -> QueryResultStreamRequest {
    new_batched_instant_vector_series_data(node_index, vec![series_data(floats, histograms)])
}

fn new_range_vector_step_data(
    series_index: i64,
    step_t: i64,
    range_start: i64,
    range_end: i64,
    floats: &[FPoint],
    histograms: &[HPoint],
) -> QueryResultStreamRequest {
    eval_response(Message::RangeVectorStepData(
        querierpb::EvaluateQueryResponseRangeVectorStepData {
            node_index: 0,
            series_index,
            step_t,
            range_start,
            range_end,
            floats: pb_floats(floats),
            histograms: pb_histograms(histograms),
        },
    ))
}

fn new_evaluation_completed_full(
    total_samples: u64,
    warnings: &[&str],
    infos: &[&str],
    per_node_stats: HashMap<i64, EncodedOperatorEvaluationStats>,
    per_node_annotations: HashMap<i64, querierpb::Annotations>,
) -> QueryResultStreamRequest {
    eval_response(Message::EvaluationCompleted(
        querierpb::EvaluateQueryResponseEvaluationCompleted {
            annotations: querierpb::Annotations {
                warnings: warnings.iter().map(|s| s.to_string()).collect(),
                infos: infos.iter().map(|s| s.to_string()).collect(),
            },
            stats: Stats {
                samples_processed: total_samples,
                ..Stats::default()
            },
            per_node_stats,
            per_node_annotations,
        },
    ))
}

fn new_evaluation_completed(
    total_samples: u64,
    warnings: &[&str],
    infos: &[&str],
) -> QueryResultStreamRequest {
    new_evaluation_completed_full(
        total_samples,
        warnings,
        infos,
        HashMap::new(),
        HashMap::new(),
    )
}

fn generate_fpoints(base_t: i64, count: usize, offset: f64) -> Vec<FPoint> {
    (0..count)
        .map(|i| FPoint::new(base_t + 1000 * i as i64, 1.0 + i as f64 + offset))
        .collect()
}

fn generate_hpoints(base_t: i64, count: usize, offset: f64) -> Vec<HPoint> {
    (0..count)
        .map(|i| {
            HPoint::new(
                base_t + 1000 * i as i64,
                Some(Arc::new(mimir_streamingpromql::FloatHistogram {
                    count: offset + i as f64,
                    ..Default::default()
                })),
            )
        })
        .collect()
}

fn series(values: &[&str], drop_name: bool) -> Vec<SeriesMetadata> {
    values
        .iter()
        .map(|value| SeriesMetadata {
            labels: Labels::from_pairs([("series", *value)]),
            drop_name,
        })
        .collect()
}

fn put_series(mut metadata: Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
    mimir_streamingpromql::types::pool::put_series_metadata_slice(&mut metadata, tracker);
}

fn put_data(
    mut data: mimir_streamingpromql::types::InstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
) {
    mimir_streamingpromql::types::pool::put_fpoint_slice(&mut data.floats, tracker);
    mimir_streamingpromql::types::pool::put_hpoint_slice(&mut data.histograms, tracker);
}

fn annotation_strings(
    annotations: &mimir_streamingpromql::types::Annotations,
) -> (Vec<String>, Vec<String>) {
    let (mut warnings, mut infos) = annotations.as_strings("", 0, 0);
    warnings.sort();
    infos.sort();
    (warnings, infos)
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestScalarExecutionResponse
#[test]
fn test_scalar_execution_response() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![Ok(new_scalar_value(&[
        (1000, 1.01),
        (2000, 2.01),
        (3000, 3.01),
    ]))]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_scalar_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    let mut d = response.get_values().unwrap();
    assert_eq!(
        d.samples,
        vec![
            FPoint::new(1000, 1.01),
            FPoint::new(2000, 2.01),
            FPoint::new(3000, 3.01)
        ]
    );
    assert_eq!(
        d.samples.capacity(),
        4,
        "should expand slice capacity to nearest power of two"
    );
    assert_ne!(f.current(), 0);
    mimir_streamingpromql::types::pool::put_fpoint_slice(&mut d.samples, &f.tracker);
    assert_eq!(f.current(), 0);
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
}

fn check_instant_series(
    response: &mut Box<dyn InstantVectorRemoteExecutionResponse>,
    f: &Fixture,
    floats: Vec<FPoint>,
    histograms: Vec<HPoint>,
) -> (usize, usize) {
    let data = response.get_next_series().unwrap();
    assert_eq!(data.floats, floats);
    assert_eq!(data.histograms, histograms);
    let caps = (data.floats.capacity(), data.histograms.capacity());
    put_data(data, &f.tracker);
    caps
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestInstantVectorExecutionResponse
#[test]
fn test_instant_vector_execution_response() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata(0, false, &["1", "2"])),
        Ok(new_instant_vector_series_data(
            0,
            &generate_fpoints(1000, 2, 0.0),
            &generate_hpoints(3000, 2, 0.0),
        )),
        Ok(new_instant_vector_series_data(
            0,
            &generate_fpoints(1000, 2, 1.0),
            &generate_hpoints(3000, 2, 1.0),
        )),
    ]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    let metadata = response.get_series_metadata().unwrap();
    assert_eq!(metadata, series(&["1", "2"], false));
    put_series(metadata, &f.tracker);
    check_instant_series(
        &mut response,
        &f,
        generate_fpoints(1000, 2, 0.0),
        generate_hpoints(3000, 2, 0.0),
    );
    check_instant_series(
        &mut response,
        &f,
        generate_fpoints(1000, 2, 1.0),
        generate_hpoints(3000, 2, 1.0),
    );
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
    assert_eq!(
        f.current(),
        0,
        "buffers should be released when closing response"
    );
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestInstantVectorExecutionResponse_Batching
#[test]
fn test_instant_vector_execution_response_batching() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata(0, false, &["1", "2"])),
        Ok(new_batched_instant_vector_series_data(
            0,
            vec![
                series_data(
                    &generate_fpoints(1000, 2, 0.0),
                    &generate_hpoints(3000, 2, 0.0),
                ),
                series_data(
                    &generate_fpoints(1000, 2, 1.0),
                    &generate_hpoints(3000, 2, 1.0),
                ),
            ],
        )),
        Ok(new_batched_instant_vector_series_data(
            0,
            vec![series_data(
                &generate_fpoints(1000, 2, 2.0),
                &generate_hpoints(3000, 2, 2.0),
            )],
        )),
    ]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    let metadata = response.get_series_metadata().unwrap();
    assert_eq!(metadata, series(&["1", "2"], false));
    put_series(metadata, &f.tracker);
    for offset in [0.0, 1.0, 2.0] {
        check_instant_series(
            &mut response,
            &f,
            generate_fpoints(1000, 2, offset),
            generate_hpoints(3000, 2, offset),
        );
    }
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
    assert_eq!(f.current(), 0);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestInstantVectorExecutionResponse_BatchedSeriesMetadata
#[test]
fn test_instant_vector_execution_response_batched_series_metadata() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata_batch(0, false, 4, &["1"])),
        Ok(new_series_metadata_batch(0, false, 4, &["2", "3"])),
        Ok(new_series_metadata_batch(0, false, 4, &["4"])),
    ]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    let metadata = response.get_series_metadata().unwrap();
    assert_eq!(metadata, series(&["1", "2", "3", "4"], false));
    put_series(metadata, &f.tracker);
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
    assert_eq!(f.current(), 0);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRangeVectorExecutionResponse_BatchedSeriesMetadata
#[test]
fn test_range_vector_execution_response_batched_series_metadata() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata_batch(0, false, 2, &["1"])),
        Ok(new_series_metadata_batch(0, false, 2, &["2"])),
    ]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_range_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    let metadata = response.get_series_metadata().unwrap();
    assert_eq!(metadata, series(&["1", "2"], false));
    put_series(metadata, &f.tracker);
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
    assert_eq!(f.current(), 0);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestInstantVectorExecutionResponse_DelayedNameRemoval
#[test]
fn test_instant_vector_execution_response_delayed_name_removal() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![Ok(new_series_metadata(0, true, &["1", "2"]))]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    let metadata = response.get_series_metadata().unwrap();
    assert_eq!(metadata, series(&["1", "2"], true));
    assert_ne!(f.current(), 0);
    put_series(metadata, &f.tracker);
    assert_eq!(f.current(), 0);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRangeVectorExecutionResponse_DelayedNameRemoval
#[test]
fn test_range_vector_execution_response_delayed_name_removal() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![Ok(new_series_metadata(0, true, &["1", "2"]))]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_range_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    let metadata = response.get_series_metadata().unwrap();
    assert_eq!(metadata, series(&["1", "2"], true));
    assert_ne!(f.current(), 0);
    put_series(metadata, &f.tracker);
    assert_eq!(f.current(), 0);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestInstantVectorExecutionResponse_PointSliceLengthNotAPowerOfTwo
#[test]
fn test_instant_vector_execution_response_point_slice_length_not_a_power_of_two() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata(0, false, &["1"])),
        Ok(new_instant_vector_series_data(
            0,
            &generate_fpoints(1000, 3, 0.0),
            &generate_hpoints(4000, 9, 0.0),
        )),
    ]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    put_series(response.get_series_metadata().unwrap(), &f.tracker);
    let caps = check_instant_series(
        &mut response,
        &f,
        generate_fpoints(1000, 3, 0.0),
        generate_hpoints(4000, 9, 0.0),
    );
    assert_eq!(
        caps,
        (4, 16),
        "should expand slice capacity to nearest power of two"
    );
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
    assert_eq!(f.current(), 0);
}

fn check_step(
    response: &mut Box<dyn RangeVectorRemoteExecutionResponse>,
    step: (i64, i64, i64),
    floats: Vec<FPoint>,
    histograms: Vec<HPoint>,
) {
    let data = response.get_next_step_samples().unwrap();
    assert_eq!((data.step_t, data.range_start, data.range_end), step);
    let fv = data.floats.as_ref().unwrap();
    assert_eq!(fv.count(), floats.len());
    for (i, point) in floats.iter().enumerate() {
        assert_eq!(
            fv.point_at(i),
            *point,
            "expected points at index {i} to be equal"
        );
    }
    let hv = data.histograms.as_ref().unwrap();
    assert_eq!(hv.count(), histograms.len());
    for (i, point) in histograms.iter().enumerate() {
        assert_eq!(
            hv.point_at(i),
            *point,
            "expected points at index {i} to be equal"
        );
    }
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRangeVectorExecutionResponse
#[test]
fn test_range_vector_execution_response() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata(0, false, &["1", "2"])),
        Ok(new_range_vector_step_data(
            0,
            1000,
            500,
            4000,
            &generate_fpoints(1000, 2, 0.0),
            &generate_hpoints(3000, 2, 0.0),
        )),
        Ok(new_range_vector_step_data(
            0,
            2000,
            1500,
            5000,
            &generate_fpoints(1000, 2, 1.0),
            &generate_hpoints(3000, 2, 1.0),
        )),
        Ok(new_range_vector_step_data(
            1,
            1000,
            500,
            4000,
            &generate_fpoints(1000, 2, 2.0),
            &generate_hpoints(3000, 2, 2.0),
        )),
        Ok(new_range_vector_step_data(
            1,
            2000,
            1500,
            5000,
            &generate_fpoints(1000, 2, 3.0),
            &generate_hpoints(3000, 2, 3.0),
        )),
    ]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_range_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    let metadata = response.get_series_metadata().unwrap();
    assert_eq!(metadata, series(&["1", "2"], false));
    put_series(metadata, &f.tracker);
    response.advance_to_next_series().unwrap();
    check_step(
        &mut response,
        (1000, 500, 4000),
        generate_fpoints(1000, 2, 0.0),
        generate_hpoints(3000, 2, 0.0),
    );
    check_step(
        &mut response,
        (2000, 1500, 5000),
        generate_fpoints(1000, 2, 1.0),
        generate_hpoints(3000, 2, 1.0),
    );
    response.advance_to_next_series().unwrap();
    check_step(
        &mut response,
        (1000, 500, 4000),
        generate_fpoints(1000, 2, 2.0),
        generate_hpoints(3000, 2, 2.0),
    );
    check_step(
        &mut response,
        (2000, 1500, 5000),
        generate_fpoints(1000, 2, 3.0),
        generate_hpoints(3000, 2, 3.0),
    );
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
    assert_eq!(
        f.current(),
        0,
        "buffers should be released when closing response"
    );
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRangeVectorExecutionResponse_ExpectedSeriesMismatch
#[test]
fn test_range_vector_execution_response_expected_series_mismatch() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata(0, false, &["1", "2"])),
        Ok(new_range_vector_step_data(
            0,
            1000,
            500,
            4000,
            &generate_fpoints(1000, 2, 0.0),
            &generate_hpoints(3000, 2, 0.0),
        )),
        Ok(new_range_vector_step_data(
            0,
            2000,
            1500,
            5000,
            &generate_fpoints(1000, 2, 1.0),
            &generate_hpoints(3000, 2, 1.0),
        )),
    ]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_range_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    put_series(response.get_series_metadata().unwrap(), &f.tracker);
    response.advance_to_next_series().unwrap();
    check_step(
        &mut response,
        (1000, 500, 4000),
        generate_fpoints(1000, 2, 0.0),
        generate_hpoints(3000, 2, 0.0),
    );
    // Advancing early fails reading the next step.
    response.advance_to_next_series().unwrap();
    let err = response.get_next_step_samples().unwrap_err();
    assert_eq!(
        err.to_string(),
        "expected data for series index 1, but got data for series index 0"
    );
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
    assert_eq!(f.current(), 0);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRangeVectorExecutionResponse_PointSliceLengthNotAPowerOfTwo
#[test]
fn test_range_vector_execution_response_point_slice_length_not_a_power_of_two() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata(0, false, &["1"])),
        Ok(new_range_vector_step_data(
            0,
            1000,
            500,
            6000,
            &generate_fpoints(1000, 3, 0.0),
            &generate_hpoints(4000, 3, 0.0),
        )),
    ]);
    let group = f.group(frontend_with(&stream), Config::default(), true, None);
    let mut response = group
        .create_range_vector_execution(dummy_node(), instant())
        .unwrap();
    response.start().unwrap();
    put_series(response.get_series_metadata().unwrap(), &f.tracker);
    response.advance_to_next_series().unwrap();
    check_step(
        &mut response,
        (1000, 500, 6000),
        generate_fpoints(1000, 3, 0.0),
        generate_hpoints(4000, 3, 0.0),
    );
    response.close();
    assert!(stream.closed.load(Ordering::Acquire));
    assert_eq!(f.current(), 0);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestExecutionResponses_FinishedReadingAndFinalize
#[test]
fn test_execution_responses_finished_reading_and_finalize() {
    let time_range = instant();
    let expected_error = FrontendError::Api(ApiError::new(
        ApiErrorKind::Unavailable,
        "something went wrong",
    ));
    let warnings = ["warning #1", "warning #2"];
    let infos = ["info #1", "info #2"];
    let node_stats: HashMap<i64, EncodedOperatorEvaluationStats> = HashMap::from([(
        0,
        EncodedOperatorEvaluationStats {
            time_range: time_range.encode(),
            all_series: EncodedSubsetStats {
                samples_processed_per_step: vec![123],
                samples_read_if_subsequent_step: vec![123],
                samples_read_if_first_step: vec![123],
                ..Default::default()
            },
            subsets: Vec::new(),
        },
    )]);
    let scalar = || new_scalar_value(&[(1000, 2.0)]);
    let scenarios: Vec<(&str, bool, bool, Vec<MockResponse>)> = vec![
        (
            "next message is an error",
            false,
            false,
            vec![Err(expected_error.clone())],
        ),
        (
            "EvaluationCompleted with per-node stats",
            true,
            true,
            vec![Ok(new_evaluation_completed_full(
                1234,
                &warnings,
                &infos,
                node_stats.clone(),
                HashMap::new(),
            ))],
        ),
        (
            "EvaluationCompleted without per-node stats",
            true,
            false,
            vec![Ok(new_evaluation_completed(1234, &warnings, &infos))],
        ),
        (
            "eventually EvaluationCompleted with per-node stats",
            true,
            true,
            vec![
                Ok(scalar()),
                Ok(scalar()),
                Ok(new_evaluation_completed_full(
                    1234,
                    &warnings,
                    &infos,
                    node_stats.clone(),
                    HashMap::new(),
                )),
            ],
        ),
        (
            "eventually an error",
            false,
            false,
            vec![Ok(scalar()), Ok(scalar()), Err(expected_error.clone())],
        ),
    ];
    for (name, expect_success, expect_per_node_stats, responses) in scenarios {
        for kind in ["scalar", "instant vector", "range vector"] {
            let f = Fixture::new();
            let stream = MockResponseStream::new(responses.clone());
            let group = f.group(frontend_with(&stream), Config::default(), true, None);
            let mut response: Box<dyn RemoteExecutionResponse> = match kind {
                "scalar" => Box::new(ScalarBox(
                    group
                        .create_scalar_execution(dummy_node(), time_range)
                        .unwrap(),
                )),
                "instant vector" => Box::new(InstantBox(
                    group
                        .create_instant_vector_execution(dummy_node(), time_range)
                        .unwrap(),
                )),
                _ => Box::new(RangeBox(
                    group
                        .create_range_vector_execution(dummy_node(), time_range)
                        .unwrap(),
                )),
            };
            response.start().unwrap();
            let overall = response.finished_reading();
            if !expect_success {
                assert_eq!(
                    overall.unwrap_err().to_string(),
                    expected_error.to_string(),
                    "{name}/{kind}"
                );
                continue;
            }
            assert_eq!(overall.unwrap().samples_processed, 1234, "{name}/{kind}");
            let mut expected = OperatorEvaluationStats::new_with_tracker(
                time_range,
                Arc::clone(&f.tracker),
                SafeStats::default(),
                0,
            )
            .unwrap();
            if expect_per_node_stats {
                expected
                    .track_sample_for_instant_vector_selector(time_range.start_t, 123, &[], 0)
                    .unwrap();
            }
            let (stats, annotations) = response.finalize().unwrap();
            assert_eq!(stats.encode(), expected.encode(), "{name}/{kind}");
            let (w, i) = annotation_strings(&annotations);
            assert_eq!(w, warnings, "{name}/{kind}");
            assert_eq!(i, infos, "{name}/{kind}");
        }
    }
}

struct ScalarBox(Box<dyn ScalarRemoteExecutionResponse>);
struct InstantBox(Box<dyn InstantVectorRemoteExecutionResponse>);
struct RangeBox(Box<dyn RangeVectorRemoteExecutionResponse>);

macro_rules! delegate_response {
    ($t:ty) => {
        impl RemoteExecutionResponse for $t {
            fn start(&mut self) -> Result<(), mimir_streamingpromql::types::Error> {
                self.0.start()
            }
            fn finished_reading(&mut self) -> Result<Stats, mimir_streamingpromql::types::Error> {
                self.0.finished_reading()
            }
            fn finalize(
                &mut self,
            ) -> Result<
                (
                    OperatorEvaluationStats,
                    mimir_streamingpromql::types::Annotations,
                ),
                mimir_streamingpromql::types::Error,
            > {
                self.0.finalize()
            }
            fn close(&mut self) {
                self.0.close()
            }
        }
    };
}
delegate_response!(ScalarBox);
delegate_response!(InstantBox);
delegate_response!(RangeBox);

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_TranslatesNotAcceptableErrorToInternal
#[test]
fn test_remote_execution_group_evaluator_translates_not_acceptable_error_to_internal() {
    let not_acceptable = FrontendError::Api(ApiError::new(
        ApiErrorKind::NotAcceptable,
        "query plan has version 123, but the maximum supported query plan version is 1",
    ));
    for while_finishing in [false, true] {
        let f = Fixture::new();
        let stream = MockResponseStream::new(vec![Err(not_acceptable.clone())]);
        let request = RequestContext::background();
        let group = f.group(
            frontend_with(&stream),
            Config::default(),
            false,
            Some(request),
        );
        let mut response = group
            .create_scalar_execution(dummy_node(), instant())
            .unwrap();
        response.start().unwrap();
        let err = if while_finishing {
            response.finished_reading().unwrap_err()
        } else {
            response.get_values().unwrap_err()
        };
        assert_eq!(
            err.to_string(),
            "querier rejected request as not acceptable: query plan has version 123, but the maximum supported query plan version is 1"
        );
    }
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestDecodeEvaluationCompletedMessage
#[test]
fn test_decode_evaluation_completed_message() {
    let msg = querierpb::EvaluateQueryResponseEvaluationCompleted {
        annotations: querierpb::Annotations {
            warnings: vec![
                "warning: something isn't quite right".into(),
                "warning: something else isn't quite right".into(),
            ],
            infos: vec![
                "info: you should know about this".into(),
                "info: you should know about this too".into(),
            ],
        },
        stats: Stats {
            samples_processed: 1234,
            ..Stats::default()
        },
        per_node_stats: HashMap::from([(
            123,
            EncodedOperatorEvaluationStats {
                all_series: EncodedSubsetStats {
                    samples_processed_per_step: vec![100],
                    samples_read_if_subsequent_step: vec![200],
                    samples_read_if_first_step: vec![300],
                    ..Default::default()
                },
                ..Default::default()
            },
        )]),
        per_node_annotations: HashMap::new(),
    };
    let (combined, overall, per_node_stats, per_node_annotations) =
        decode_evaluation_completed_message(msg.clone());
    assert_eq!(overall, msg.stats);
    assert_eq!(per_node_stats, msg.per_node_stats);
    let decoded = mimir_frontend::v2::remoteexec::decode_annotations(&combined.unwrap());
    let (w, i) = annotation_strings(&decoded);
    assert_eq!(
        w,
        [
            "warning: something else isn't quite right",
            "warning: something isn't quite right"
        ]
    );
    assert_eq!(
        i,
        [
            "info: you should know about this",
            "info: you should know about this too"
        ]
    );
    assert!(per_node_annotations.is_empty());
}

type TwoInstantNodes = (
    Arc<MockFrontend>,
    Arc<MockResponseStream>,
    RemoteExecutionGroupEvaluator,
    Box<dyn InstantVectorRemoteExecutionResponse>,
    Box<dyn InstantVectorRemoteExecutionResponse>,
);

fn two_instant_nodes(f: &Fixture, responses: Vec<MockResponse>) -> TwoInstantNodes {
    let stream = MockResponseStream::new(responses);
    let frontend = frontend_with(&stream);
    let group = f.group(Arc::clone(&frontend), Config::default(), false, None);
    let resp1 = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    let resp2 = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    (frontend, stream, group, resp1, resp2)
}

fn start_both(
    frontend: &MockFrontend,
    resp1: &mut Box<dyn InstantVectorRemoteExecutionResponse>,
    resp2: &mut Box<dyn InstantVectorRemoteExecutionResponse>,
) {
    resp1.start().unwrap();
    assert_eq!(frontend.request_count.load(Ordering::SeqCst), 1);
    resp2.start().unwrap();
    assert_eq!(frontend.request_count.load(Ordering::SeqCst), 1);
}

fn floats(points: &[(i64, f64)]) -> Vec<FPoint> {
    points.iter().map(|(t, v)| FPoint::new(*t, *v)).collect()
}

fn assert_no_buffered(group: &RemoteExecutionGroupEvaluator) {
    for idx in 0..group.node_stream_count() {
        assert_eq!(
            group.node_stream_buffer_len(idx),
            0,
            "expected node at index {idx} to have nothing buffered"
        );
    }
}

fn standard_two_node_messages() -> Vec<MockResponse> {
    vec![
        Ok(new_series_metadata(0, false, &["1"])),
        Ok(new_series_metadata(1, false, &["2", "3"])),
        Ok(new_instant_vector_series_data(
            0,
            &floats(&[(1000, 11.0), (2000, 12.0)]),
            &[],
        )),
        Ok(new_instant_vector_series_data(
            1,
            &floats(&[(1000, 21.0), (2000, 22.0)]),
            &[],
        )),
        Ok(new_instant_vector_series_data(
            1,
            &floats(&[(1000, 31.0), (2000, 32.0)]),
            &[],
        )),
        Ok(new_evaluation_completed(
            1234,
            &["a warning annotation"],
            &["an info annotation"],
        )),
    ]
}

fn assert_group_annotations(
    annotations: &mimir_streamingpromql::types::Annotations,
    warning: &str,
    info: &str,
) {
    let (w, i) = annotation_strings(annotations);
    assert_eq!(w, [warning]);
    assert_eq!(i, [info]);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_ReadingMessagesInReturnedOrder
#[test]
fn test_remote_execution_group_evaluator_reading_messages_in_returned_order() {
    let f = Fixture::new();
    let (frontend, stream, group, mut resp1, mut resp2) = two_instant_nodes(
        &f,
        vec![
            Ok(new_series_metadata(0, false, &["1"])),
            Ok(new_instant_vector_series_data(
                0,
                &floats(&[(1000, 11.0), (2000, 12.0)]),
                &[],
            )),
            Ok(new_series_metadata(1, false, &["2"])),
            Ok(new_instant_vector_series_data(
                1,
                &floats(&[(1000, 21.0), (2000, 22.0)]),
                &[],
            )),
            Ok(new_evaluation_completed(
                1234,
                &["a warning annotation"],
                &["an info annotation"],
            )),
        ],
    );
    start_both(&frontend, &mut resp1, &mut resp2);
    assert_eq!(resp1.get_series_metadata().unwrap(), series(&["1"], false));
    assert_no_buffered(&group);
    assert_eq!(
        resp1.get_next_series().unwrap().floats,
        floats(&[(1000, 11.0), (2000, 12.0)])
    );
    assert_no_buffered(&group);
    assert_eq!(
        resp1.finished_reading().unwrap(),
        Stats::default(),
        "should not return statistics for first node"
    );
    assert_no_buffered(&group);
    assert_eq!(
        resp1.get_next_series().unwrap_err().to_string(),
        "can't read next message for node stream at index 0, as it is already finished"
    );
    assert_eq!(resp2.get_series_metadata().unwrap(), series(&["2"], false));
    assert_eq!(
        resp2.get_next_series().unwrap().floats,
        floats(&[(1000, 21.0), (2000, 22.0)])
    );
    assert_no_buffered(&group);
    assert_eq!(resp2.finished_reading().unwrap().samples_processed, 1234);
    assert_no_buffered(&group);
    let (_, annotations) = resp1.finalize().unwrap();
    assert_group_annotations(&annotations, "a warning annotation", "an info annotation");
    let (_, annotations) = resp2.finalize().unwrap();
    assert!(
        annotations.is_empty(),
        "annotations are returned to the first node that calls Finalize"
    );
    assert_eq!(
        resp2.get_next_series().unwrap_err().to_string(),
        "can't read next message for node stream at index 1, as it is already finished"
    );
    assert!(
        stream.closed.load(Ordering::Acquire),
        "stream should be closed after FinishedReading on last node"
    );
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_ReadingMessagesOutOfOrder
#[test]
fn test_remote_execution_group_evaluator_reading_messages_out_of_order() {
    let f = Fixture::new();
    let (frontend, stream, group, mut resp1, mut resp2) = two_instant_nodes(
        &f,
        vec![
            Ok(new_series_metadata(0, false, &["1", "2"])),
            Ok(new_series_metadata(1, false, &["3", "4"])),
            Ok(new_instant_vector_series_data(
                1,
                &floats(&[(1000, 31.0), (2000, 32.0)]),
                &[],
            )),
            Ok(new_instant_vector_series_data(
                0,
                &floats(&[(1000, 11.0), (2000, 12.0)]),
                &[],
            )),
            Ok(new_instant_vector_series_data(
                0,
                &floats(&[(1000, 21.0), (2000, 22.0)]),
                &[],
            )),
            Ok(new_instant_vector_series_data(
                1,
                &floats(&[(1000, 41.0), (2000, 42.0)]),
                &[],
            )),
            Ok(new_evaluation_completed(
                1234,
                &["a warning annotation"],
                &["an info annotation"],
            )),
        ],
    );
    start_both(&frontend, &mut resp1, &mut resp2);
    assert_eq!(
        resp2.get_series_metadata().unwrap(),
        series(&["3", "4"], false)
    );
    assert_eq!(group.node_stream_buffer_len(0), 1);
    assert_eq!(group.node_stream_buffer_len(1), 0);
    assert_eq!(
        resp2.get_next_series().unwrap().floats,
        floats(&[(1000, 31.0), (2000, 32.0)])
    );
    assert_eq!(group.node_stream_buffer_len(0), 1);
    assert_eq!(group.node_stream_buffer_len(1), 0);
    assert_eq!(
        resp1.get_series_metadata().unwrap(),
        series(&["1", "2"], false)
    );
    assert_no_buffered(&group);
    assert_eq!(
        resp1.get_next_series().unwrap().floats,
        floats(&[(1000, 11.0), (2000, 12.0)])
    );
    assert_no_buffered(&group);
    assert_eq!(resp1.finished_reading().unwrap(), Stats::default());
    assert_no_buffered(&group);
    assert_eq!(resp2.finished_reading().unwrap().samples_processed, 1234);
    assert_no_buffered(&group);
    assert!(stream.closed.load(Ordering::Acquire));
    let (_, annotations) = resp1.finalize().unwrap();
    assert_group_annotations(&annotations, "a warning annotation", "an info annotation");
    assert!(resp2.finalize().unwrap().1.is_empty());
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_PerStepAnnotations
#[test]
fn test_remote_execution_group_evaluator_per_step_annotations() {
    let f = Fixture::new();
    let per_node = HashMap::from([
        (
            0,
            querierpb::Annotations {
                infos: vec!["an info annotation for node index 0".into()],
                warnings: vec!["a warning annotation for node index 0".into()],
            },
        ),
        (
            1,
            querierpb::Annotations {
                infos: vec!["an info annotation for node index 1".into()],
                warnings: vec!["a warning annotation for node index 1".into()],
            },
        ),
    ]);
    let (frontend, stream, group, mut resp1, mut resp2) = two_instant_nodes(
        &f,
        vec![
            Ok(new_series_metadata(0, false, &[])),
            Ok(new_series_metadata(1, false, &[])),
            Ok(new_evaluation_completed_full(
                1234,
                &[],
                &[],
                HashMap::new(),
                per_node,
            )),
        ],
    );
    start_both(&frontend, &mut resp1, &mut resp2);
    assert!(resp1.get_series_metadata().unwrap().is_empty());
    assert!(resp2.get_series_metadata().unwrap().is_empty());
    assert_eq!(resp1.finished_reading().unwrap(), Stats::default());
    assert_no_buffered(&group);
    assert_eq!(resp2.finished_reading().unwrap().samples_processed, 1234);
    assert!(stream.closed.load(Ordering::Acquire));
    let (_, annotations) = resp1.finalize().unwrap();
    assert_group_annotations(
        &annotations,
        "a warning annotation for node index 0",
        "an info annotation for node index 0",
    );
    let (_, annotations) = resp2.finalize().unwrap();
    assert_group_annotations(
        &annotations,
        "a warning annotation for node index 1",
        "an info annotation for node index 1",
    );
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_ReceiveMessageForUnexpectedNode
#[test]
fn test_remote_execution_group_evaluator_receive_message_for_unexpected_node() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![
        Ok(new_series_metadata(10, false, &["1", "2"])),
        Ok(new_evaluation_completed(
            1234,
            &["a warning annotation"],
            &["an info annotation"],
        )),
    ]);
    let frontend = frontend_with(&stream);
    let group = f.group(Arc::clone(&frontend), Config::default(), false, None);
    let mut resp = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    resp.start().unwrap();
    assert_eq!(frontend.request_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        resp.get_series_metadata().unwrap_err().to_string(),
        "received message of type *querierpb.EvaluateQueryResponse_SeriesMetadata for node with index 10, expected nodes with indices [0]"
    );
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_ReceiveUnexpectedMessageWithoutNodeIndex
#[test]
fn test_remote_execution_group_evaluator_receive_unexpected_message_without_node_index() {
    let f = Fixture::new();
    let stream = MockResponseStream::new(vec![Ok(new_evaluation_completed(
        1234,
        &["a warning annotation"],
        &["an info annotation"],
    ))]);
    let frontend = frontend_with(&stream);
    let group = f.group(Arc::clone(&frontend), Config::default(), false, None);
    let mut resp = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    resp.start().unwrap();
    assert_eq!(
        resp.get_series_metadata().unwrap_err().to_string(),
        "getNodeStreamState: unexpected message type *querierpb.EvaluateQueryResponse_EvaluationCompleted, this is a bug"
    );
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_BufferingBehaviourWithFinishedReading
#[test]
fn test_remote_execution_group_evaluator_buffering_behaviour_with_finished_reading() {
    let f = Fixture::new();
    let (frontend, stream, group, mut resp1, mut resp2) =
        two_instant_nodes(&f, standard_two_node_messages());
    start_both(&frontend, &mut resp1, &mut resp2);
    assert_eq!(
        resp2.get_series_metadata().unwrap(),
        series(&["2", "3"], false)
    );
    assert_eq!(group.node_stream_buffer_len(0), 1);
    assert_eq!(group.node_stream_buffer_len(1), 0);
    assert_eq!(resp1.finished_reading().unwrap(), Stats::default());
    assert_no_buffered(&group);
    assert_eq!(
        resp2.get_next_series().unwrap().floats,
        floats(&[(1000, 21.0), (2000, 22.0)])
    );
    assert_no_buffered(&group);
    assert_eq!(resp2.finished_reading().unwrap().samples_processed, 1234);
    assert_no_buffered(&group);
    assert!(stream.closed.load(Ordering::Acquire));
    let (_, annotations) = resp1.finalize().unwrap();
    assert_group_annotations(&annotations, "a warning annotation", "an info annotation");
    assert!(resp2.finalize().unwrap().1.is_empty());
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_BufferingBehaviourWithEarlyCloseOfOneNode
#[test]
fn test_remote_execution_group_evaluator_buffering_behaviour_with_early_close_of_one_node() {
    let f = Fixture::new();
    let (frontend, stream, group, mut resp1, mut resp2) =
        two_instant_nodes(&f, standard_two_node_messages());
    start_both(&frontend, &mut resp1, &mut resp2);
    assert_eq!(
        resp2.get_series_metadata().unwrap(),
        series(&["2", "3"], false)
    );
    assert_eq!(group.node_stream_buffer_len(0), 1);
    resp1.close();
    assert_no_buffered(&group);
    assert_eq!(
        resp2.get_next_series().unwrap().floats,
        floats(&[(1000, 21.0), (2000, 22.0)])
    );
    assert_no_buffered(&group);
    assert_eq!(resp2.finished_reading().unwrap().samples_processed, 1234);
    assert_no_buffered(&group);
    assert!(stream.closed.load(Ordering::Acquire));
    let (_, annotations) = resp2.finalize().unwrap();
    assert_group_annotations(&annotations, "a warning annotation", "an info annotation");
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_BufferingBehaviourWithCloseCalls
#[test]
fn test_remote_execution_group_evaluator_buffering_behaviour_with_close_calls() {
    let f = Fixture::new();
    let (frontend, stream, group, mut resp1, mut resp2) =
        two_instant_nodes(&f, standard_two_node_messages());
    start_both(&frontend, &mut resp1, &mut resp2);
    assert_eq!(
        resp2.get_series_metadata().unwrap(),
        series(&["2", "3"], false)
    );
    assert_eq!(group.node_stream_buffer_len(0), 1);
    resp1.close();
    assert_no_buffered(&group);
    resp1.close();
    assert_eq!(
        resp2.get_next_series().unwrap().floats,
        floats(&[(1000, 21.0), (2000, 22.0)])
    );
    assert_no_buffered(&group);
    resp2.close();
    assert_no_buffered(&group);
    assert!(
        stream.closed.load(Ordering::Acquire),
        "stream should be closed after closing last node"
    );
    resp2.close();
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_AllNodesClosedBeforeRequestSent
#[test]
fn test_remote_execution_group_evaluator_all_nodes_closed_before_request_sent() {
    let f = Fixture::new();
    let (frontend, _stream, _group, mut resp1, mut resp2) = two_instant_nodes(
        &f,
        vec![Ok(QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::Error(querierpb::Error {
                r#type: mimir_proto::cortexpb::QueryErrorType::Internal as i32,
                message: "this should never be read".into(),
            })),
        })],
    );
    resp1.close();
    resp2.close();
    resp1.start().unwrap();
    resp2.start().unwrap();
    assert_eq!(frontend.request_count.load(Ordering::SeqCst), 0);
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_SomeNodesClosedBeforeRequestSent
#[test]
fn test_remote_execution_group_evaluator_some_nodes_closed_before_request_sent() {
    let f = Fixture::new();
    let (frontend, stream, group, mut resp1, mut resp2) =
        two_instant_nodes(&f, standard_two_node_messages());
    resp1.close();
    assert_eq!(frontend.request_count.load(Ordering::SeqCst), 0);
    resp2.start().unwrap();
    assert_eq!(frontend.request_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        resp2.get_series_metadata().unwrap(),
        series(&["2", "3"], false)
    );
    assert_no_buffered(&group);
    resp2.close();
    assert_no_buffered(&group);
    assert!(stream.closed.load(Ordering::Acquire));
    resp2.close();
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_AddingNodesAfterRequestSent
#[test]
fn test_remote_execution_group_evaluator_adding_nodes_after_request_sent() {
    let f = Fixture::new();
    let frontend = Arc::new(MockFrontend::default());
    let group = f.group(Arc::clone(&frontend), Config::default(), false, None);
    let mut resp1 = group
        .create_scalar_execution(dummy_node(), instant())
        .unwrap();
    let mut resp2 = group
        .create_instant_vector_execution(dummy_node(), instant())
        .unwrap();
    resp1.start().unwrap();
    assert_eq!(frontend.request_count.load(Ordering::SeqCst), 1);
    resp2.start().unwrap();
    assert_eq!(frontend.request_count.load(Ordering::SeqCst), 1);
    assert_eq!(
        group
            .create_scalar_execution(dummy_node(), instant())
            .err()
            .unwrap()
            .to_string(),
        ERR_REQUEST_ALREADY_SENT
    );
    assert_eq!(
        group
            .create_instant_vector_execution(dummy_node(), instant())
            .err()
            .unwrap()
            .to_string(),
        ERR_REQUEST_ALREADY_SENT
    );
    assert_eq!(
        group
            .create_range_vector_execution(dummy_node(), instant())
            .err()
            .unwrap()
            .to_string(),
        ERR_REQUEST_ALREADY_SENT
    );
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_CorrectlyPassesQueriedTimeRangeAndUpdatesQueryStats
#[test]
fn test_remote_execution_group_evaluator_correctly_passes_queried_time_range_and_updates_query_stats(
) {
    let f = Fixture::new();
    let frontend = Arc::new(MockFrontend::default());
    let cfg = Config {
        look_back_delta: Duration::from_secs(7 * 60),
        ..Config::default()
    };
    let stats = SafeStats::new();
    stats.add_remote_execution_requests(12);
    let request = RequestContext::background().with_stats(stats.clone());
    let group = f.group(Arc::clone(&frontend), cfg.clone(), false, Some(request));
    let end_t = 1_700_000_040_000i64 / 60_000 * 60_000;
    let start_t = end_t - 3_600_000;
    let time_range1 = QueryTimeRange::new_range(start_t, start_t + 5 * 60_000, 60_000);
    let time_range2 = QueryTimeRange::new_range(end_t - 10 * 60_000, end_t, 60_000);
    group
        .create_instant_vector_execution(Box::new(VectorSelector::default()), time_range1)
        .unwrap();
    let mut resp = group
        .create_instant_vector_execution(Box::new(VectorSelector::default()), time_range2)
        .unwrap();
    resp.start().unwrap();
    let (min_t, max_t) = frontend.min_max_t.lock().unwrap();
    let ms = |t: SystemTime| t.duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
    assert_eq!(
        ms(min_t),
        start_t - cfg.look_back_delta.as_millis() as i64 + 1
    );
    assert_eq!(ms(max_t), end_t);
    assert_eq!(stats.load_remote_execution_request_count(), 13);
}

struct NodeWithOverriddenVersion {
    version: u64,
    child: Box<dyn Node>,
}

impl Node for NodeWithOverriddenVersion {
    fn node_type(&self) -> NodeType {
        NodeType::Test
    }
    fn child(&self, idx: usize) -> Option<&dyn Node> {
        (idx == 0).then_some(self.child.as_ref())
    }
    fn child_count(&self) -> usize {
        1
    }
    fn set_children(&mut self, _children: Vec<Box<dyn Node>>) -> Result<(), String> {
        Err("not supported".into())
    }
    fn replace_child(&mut self, _idx: usize, _child: Box<dyn Node>) -> Result<(), String> {
        Err("not supported".into())
    }
    fn equivalent_to_ignoring_hints_and_children(&self, _other: &dyn Node) -> bool {
        false
    }
    fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
        Err("not supported".into())
    }
    fn describe(&self) -> String {
        String::new()
    }
    fn children_labels(&self) -> Vec<String> {
        Vec::new()
    }
    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        self.child.children_time_range(time_range)
    }
    fn result_type(&self) -> Result<ValueType, String> {
        Err("not supported".into())
    }
    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        self.child
            .queried_time_range(query_time_range, lookback_delta)
    }
    fn expression_position(&self) -> Result<mimir_promql::PositionRange, String> {
        Err("not supported".into())
    }
    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QueryPlanVersion(self.version))
    }
    fn get_node_id(&self) -> i64 {
        0
    }
    fn set_node_id(&mut self, _id: i64) {}
    fn type_name(&self) -> &'static str {
        "NodeWithOverriddenVersion"
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(mimir_proto::streamingpromqlpb::core::StringLiteralDetails {
            value: "nodeWithOverriddenVersion dummy value".into(),
            ..Default::default()
        }
        .encode_to_vec())
    }
    fn decode_proto_details(&mut self, _details: &[u8]) -> Result<(), String> {
        Err("not supported".into())
    }
    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(Self {
            version: self.version,
            child: self.child.clone_box(),
        })
    }
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_SendsQueryPlanVersion
#[test]
fn test_remote_execution_group_evaluator_sends_query_plan_version() {
    let f = Fixture::new();
    let frontend = Arc::new(MockFrontend::default());
    let group = f.group(Arc::clone(&frontend), Config::default(), false, None);
    let literal = || {
        let mut n = NumberLiteral::default();
        n.details.value = 1234.0;
        Box::new(n) as Box<dyn Node>
    };
    let node1 = NodeWithOverriddenVersion {
        version: 44,
        child: Box::new(NodeWithOverriddenVersion {
            version: 55,
            child: literal(),
        }),
    };
    let node2 = NodeWithOverriddenVersion {
        version: 43,
        child: Box::new(NodeWithOverriddenVersion {
            version: 56,
            child: literal(),
        }),
    };
    group
        .create_instant_vector_execution(Box::new(node1), instant())
        .unwrap();
    let mut resp = group
        .create_instant_vector_execution(Box::new(node2), instant())
        .unwrap();
    resp.start().unwrap();
    let request = frontend.request.lock().clone().unwrap();
    assert_eq!(
        request.plan.version, 56,
        "should match the highest version required by all nodes and their children"
    );
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecutionGroupEvaluator_RegisterAfterSealFails
#[test]
fn test_remote_execution_group_evaluator_register_after_seal_fails() {
    let f = Fixture::new();
    let scope = QueueReservationScope::new();
    let member = scope.register().unwrap();
    member.seal_and_reserve(|_| None);
    let ctx = context_with_reservation_scope(&RequestContext::background(), scope.clone());
    let group = f.group(
        Arc::new(MockFrontend::default()),
        Config {
            queue_reservation_enabled: true,
            ..Config::default()
        },
        true,
        Some(ctx),
    );
    let err = group
        .create_scalar_execution(dummy_node(), instant())
        .err()
        .unwrap();
    assert_eq!(
        err.to_string(),
        "remote execution group registered after the reservation scope was sealed"
    );
    scope.close(false);
}

fn eager(f: &Fixture, inner: Arc<dyn ResponseStream>) -> EagerLoadingResponseStream {
    EagerLoadingResponseStream::new(
        RequestContext::background(),
        inner,
        Arc::clone(&f.tracker),
        f.runtime.handle(),
    )
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestEagerLoadingResponseStream_ShouldBufferAllMessagesEvenIfNoNextCallWaiting
#[test]
fn test_eager_loading_response_stream_should_buffer_all_messages_even_if_no_next_call_waiting() {
    let f = Fixture::new();
    let msgs = [
        new_string_message("first message"),
        new_string_message("second message"),
        new_string_message("third message"),
    ];
    let inner = MockResponseStream::new(msgs.iter().cloned().map(Ok).collect());
    let stream = eager(&f, inner);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while stream.buffer_len() < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "buffer should be populated even if no Next() call waiting"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let ctx = RequestContext::background();
    for msg in msgs {
        assert_eq!(f.runtime.block_on(stream.next(&ctx)).unwrap(), msg);
    }
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestEagerLoadingResponseStream_ShouldWaitForDataIfBufferEmpty
#[test]
fn test_eager_loading_response_stream_should_wait_for_data_if_buffer_empty() {
    let f = Fixture::new();
    let msgs = [
        new_string_message("first message"),
        new_string_message("second message"),
        new_string_message("third message"),
    ];
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let inner = Arc::new(MockResponseStream {
        release: Some(Arc::clone(&release)),
        responses: Mutex::new(msgs.iter().cloned().map(Ok).collect()),
        closed: AtomicBool::new(false),
    });
    let stream = eager(&f, inner);
    let releaser = Arc::clone(&release);
    f.runtime.spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        releaser.add_permits(tokio::sync::Semaphore::MAX_PERMITS / 2);
    });
    let ctx = RequestContext::background();
    for msg in msgs {
        assert_eq!(f.runtime.block_on(stream.next(&ctx)).unwrap(), msg);
    }
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestEagerLoadingResponseStream_ErrorReturnedByInnerStream
#[test]
fn test_eager_loading_response_stream_error_returned_by_inner_stream() {
    let f = Fixture::new();
    let inner = MockResponseStream::new(vec![Err(FrontendError::message("something went wrong"))]);
    let stream = eager(&f, inner);
    let ctx = RequestContext::background();
    assert_eq!(
        f.runtime
            .block_on(stream.next(&ctx))
            .unwrap_err()
            .to_string(),
        "something went wrong"
    );
    assert_eq!(
        f.runtime
            .block_on(stream.next(&ctx))
            .unwrap_err()
            .to_string(),
        "something went wrong",
        "error should be returned on subsequent Next() calls"
    );
}

struct NeverReturns {
    release: Arc<tokio::sync::Notify>,
    next_called: Arc<tokio::sync::Notify>,
    released: AtomicBool,
}

#[async_trait]
impl ResponseStream for NeverReturns {
    async fn next(&self, _ctx: &RequestContext) -> Result<QueryResultStreamRequest, FrontendError> {
        let released = self.release.notified();
        tokio::pin!(released);
        released.as_mut().enable();
        self.next_called.notify_one();
        if !self.released.load(Ordering::Acquire) {
            released.await;
        }
        Err(FrontendError::message("mock response stream closed"))
    }

    fn close(&self) {
        self.released.store(true, Ordering::Release);
        self.release.notify_waiters();
    }
}

fn never_returns() -> Arc<NeverReturns> {
    Arc::new(NeverReturns {
        release: Arc::new(tokio::sync::Notify::new()),
        next_called: Arc::new(tokio::sync::Notify::new()),
        released: AtomicBool::new(false),
    })
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestEagerLoadingResponseStream_AbortsNextCallOnContextCancellation
#[test]
fn test_eager_loading_response_stream_aborts_next_call_on_context_cancellation() {
    let f = Fixture::new();
    let inner = never_returns();
    let stream = eager(&f, inner.clone());
    let ctx = RequestContext::background().child();
    let canceller = ctx.clone();
    f.runtime.spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        canceller.cancel(FrontendError::Canceled("something has timed out".into()));
    });
    assert_eq!(
        f.runtime
            .block_on(stream.next(&ctx))
            .unwrap_err()
            .to_string(),
        "something has timed out"
    );
    inner.close();
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestEagerLoadingResponseStream_ClosesInnerStreamWhenClosed
#[test]
fn test_eager_loading_response_stream_closes_inner_stream_when_closed() {
    let f = Fixture::new();
    let inner = MockResponseStream::new(Vec::new());
    let stream = eager(&f, inner.clone());
    stream.close();
    assert!(inner.closed.load(Ordering::Acquire));
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestEagerLoadingResponseStream_ClosedWhileBuffering
#[test]
fn test_eager_loading_response_stream_closed_while_buffering() {
    let f = Fixture::new();
    let inner = never_returns();
    let next_called = Arc::clone(&inner.next_called);
    let stream = eager(&f, inner);
    f.runtime.block_on(next_called.notified());
    stream.close();
    let err = f
        .runtime
        .block_on(stream.next(&RequestContext::background()))
        .unwrap_err();
    assert!(err.to_string().contains("stream closed"), "{err}");
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestResponseStreamBuffer
#[test]
fn test_response_stream_buffer() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let buffered = || {
        tracker.current_estimated_memory_consumption_bytes_by_source(
            MemoryConsumptionSource::BufferedQuerierResponses,
        )
    };
    let mut buf = ResponseStreamBuffer::new(Arc::clone(&tracker));
    assert!(!buf.any());
    let msg = |s: &str| BufferedMessage {
        payload: Some(new_string_message(s)),
        err: None,
    };
    let size = |m: &BufferedMessage| m.payload.as_ref().unwrap().encoded_len() as u64;
    let (m1, m2, m3, m4, m5, m6) = (
        msg("first message"),
        msg("second message"),
        msg("third message"),
        msg("fourth message"),
        msg("fifth message"),
        msg("sixth message"),
    );
    buf.push(m1.clone()).unwrap();
    assert!(buf.any());
    assert_eq!(buffered(), size(&m1));
    assert_eq!(buf.pop().payload, m1.payload);
    assert!(!buf.any());
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
    assert_eq!((buf.start_index(), buf.len(), buf.capacity()), (0, 0, 1));

    for m in [&m1, &m2, &m3] {
        buf.push(m.clone()).unwrap();
    }
    assert_eq!(buffered(), size(&m1) + size(&m2) + size(&m3));
    for m in [&m1, &m2, &m3] {
        assert_eq!(buf.pop().payload, m.payload);
    }
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
    assert_eq!((buf.start_index(), buf.len(), buf.capacity()), (0, 0, 4));

    for m in [&m1, &m2, &m3, &m4] {
        buf.push(m.clone()).unwrap();
    }
    assert_eq!(buf.capacity(), 4);
    assert_eq!(buf.pop().payload, m1.payload);
    assert_eq!(buffered(), size(&m2) + size(&m3) + size(&m4));
    buf.push(m5.clone()).unwrap();
    assert_eq!(
        buf.capacity(),
        4,
        "buffer should have wrapped around inside slice"
    );
    assert_eq!(
        buf.start_index(),
        1,
        "buffer should not have shifted elements in slice"
    );
    buf.push(m6.clone()).unwrap();
    assert_eq!(buf.capacity(), 8, "slice should have been expanded");
    assert_eq!(
        buf.start_index(),
        0,
        "buffer should have shifted elements in slice"
    );
    assert_eq!(
        buffered(),
        size(&m2) + size(&m3) + size(&m4) + size(&m5) + size(&m6)
    );
    for m in [&m2, &m3, &m4, &m5, &m6] {
        assert_eq!(buf.pop().payload, m.payload);
    }
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}
