//! Store-gateway gRPC client factory and client pool used by the querier.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/store_gateway_client.go

#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::{Buf, Bytes};
use http_body::Body as HttpBody;
use http_body_util::{combinators::UnsyncBoxBody, BodyExt};
use mimir_common::grpc_compression::GrpcCompressionChannel;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::{timer_service, ManagedBasicService};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_proto::storegatewaypb::store_gateway_client::StoreGatewayClient as RawStoreGatewayClient;
use tower::Service;

#[derive(Clone)]
struct StoreGatewayGrpcClient {
    inner: RawStoreGatewayClient<GrpcCompressionChannel<ByteCountingService<Channel>>>,
    cluster_validation_label: String,
    invalid_cluster_validation: RequestInvalidClusterValidationLabels,
}

impl StoreGatewayGrpcClient {
    fn new(
        inner: GrpcCompressionChannel<ByteCountingService<Channel>>,
        cluster_validation_label: String,
        invalid_cluster_validation: RequestInvalidClusterValidationLabels,
    ) -> Self {
        Self {
            inner: RawStoreGatewayClient::new(inner)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
            cluster_validation_label,
            invalid_cluster_validation,
        }
    }

    fn handle_unary_error(&self, method: &str, status: Status) -> Status {
        if !self.cluster_validation_label.is_empty() && is_invalid_cluster_label(&status) {
            let msg = format!("request rejected by the server: {}", status.message());
            self.invalid_cluster_validation.report(&msg, method);
            return Status::internal(msg);
        }
        wrap_store_gateway_status(status)
    }

    async fn series(
        &mut self,
        request: SeriesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
        let mut request = tonic::Request::new(request);
        *request.metadata_mut() = outgoing_metadata(context);
        self.inner
            .series(request)
            .await
            .map_err(wrap_store_gateway_status)
    }

    async fn label_names(
        &mut self,
        request: LabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status> {
        let mut request = tonic::Request::new(request);
        *request.metadata_mut() =
            outgoing_unary_metadata(context, &self.cluster_validation_label);
        self.inner
            .label_names(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| {
                self.handle_unary_error("/gatewaypb.StoreGateway/LabelNames", status)
            })
    }

    async fn label_values(
        &mut self,
        request: LabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, Status> {
        let mut request = tonic::Request::new(request);
        *request.metadata_mut() =
            outgoing_unary_metadata(context, &self.cluster_validation_label);
        self.inner
            .label_values(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| {
                self.handle_unary_error("/gatewaypb.StoreGateway/LabelValues", status)
            })
    }

    async fn search_label_names(
        &mut self,
        request: SearchLabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let mut request = tonic::Request::new(request);
        *request.metadata_mut() = outgoing_metadata(context);
        self.inner
            .search_label_names(request)
            .await
            .map_err(wrap_store_gateway_status)
    }

    async fn search_label_values(
        &mut self,
        request: SearchLabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let mut request = tonic::Request::new(request);
        *request.metadata_mut() = outgoing_metadata(context);
        self.inner
            .search_label_values(request)
            .await
            .map_err(wrap_store_gateway_status)
    }
}

fn wrap_store_gateway_status(err: Status) -> Status {
    match mimir_proto::storegatewaypb::wrap_grpc_error_with_context_error(None, err) {
        Ok(status) => status,
        Err(err) => err.status().clone(),
    }
}
use mimir_proto::storepb::{
    LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
    SearchLabelNamesRequest, SearchLabelValuesRequest, SearchResultBatch, SeriesRequest,
    SeriesResponse,
};
use mimir_ring::ring::replication_strategy::{Operation, REPORTING};
use mimir_ring::ring::{Ring, RingError};
use prometheus::{Counter, CounterVec, Gauge, HistogramOpts, Opts, Registry};
use tonic::transport::Channel;
use tonic::Status;

pub const CLIENT_REQUEST_DURATION_METRIC: &str =
    "cortex_storegateway_client_request_duration_seconds";
pub const CLIENT_TRANSFERRED_BYTES_METRIC: &str =
    "cortex_storegateway_client_transferred_bytes_total";
pub const CLIENTS_METRIC: &str = "cortex_storegateway_clients";
pub const INVALID_CLUSTER_VALIDATION_METRIC: &str =
    "cortex_client_invalid_cluster_validation_label_requests_total";
const SERIES_OPERATION: &str = "/gatewaypb.StoreGateway/Series";
const SEARCH_LABEL_NAMES_OPERATION: &str = "/gatewaypb.StoreGateway/SearchLabelNames";
const SEARCH_LABEL_VALUES_OPERATION: &str = "/gatewaypb.StoreGateway/SearchLabelValues";
pub const GRPC_CONTEXT_METADATA_TENANT_ID: &str = "__org_id__";
pub const GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT: &str = "__bktidx_updated_at__";
pub const METADATA_CLUSTER_VALIDATION_LABEL_KEY: &str = "x-cluster";

#[derive(Clone, Debug, Default)]
pub struct StoreGatewayRequestContext {
    pub tenant_id: Option<String>,
    pub bucket_index_updated_at: Option<i64>,
    /// Cancelled when the query is cancelled or its querier is closed.
    pub cancellation: Option<crate::block_streaming::StreamContext>,
}

impl PartialEq for StoreGatewayRequestContext {
    fn eq(&self, other: &Self) -> bool {
        self.tenant_id == other.tenant_id
            && self.bucket_index_updated_at == other.bucket_index_updated_at
    }
}

impl Eq for StoreGatewayRequestContext {}

/// Go `dskit/middleware/grpc_instrumentation.go` status_code label for a finished gRPC call.
fn status_code_label(err: Option<&Status>) -> String {
    match err {
        None => "2xx".to_string(),
        Some(status) if status.code() == tonic::Code::Cancelled => "cancel".to_string(),
        Some(status) if (100..600).contains(&(status.code() as i32)) => {
            format!("{}xx", status.code() as i32 / 100)
        }
        Some(_) => "error".to_string(),
    }
}

/// Records the duration of a streaming call exactly once, when the stream ends or is dropped.
/// A stream dropped before it finished is recorded as `cancel`.
pub struct StreamMetricsGuard {
    request_duration: prometheus::HistogramVec,
    operation: &'static str,
    started: Instant,
    recorded: std::sync::atomic::AtomicBool,
}

impl StreamMetricsGuard {
    pub fn new(
        request_duration: prometheus::HistogramVec,
        operation: &'static str,
        started: Instant,
    ) -> Self {
        Self {
            request_duration,
            operation,
            started,
            recorded: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn record_once(&self, status_code: &str) {
        if self
            .recorded
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        self.request_duration
            .with_label_values(&[self.operation, status_code])
            .observe(self.started.elapsed().as_secs_f64());
    }

    pub fn finish_ok(&self) {
        self.record_once("2xx");
    }

    pub fn finish_err(&self, status: &Status) {
        self.record_once(&status_code_label(Some(status)));
    }

    pub fn finish_canceled(&self) {
        self.record_once("cancel");
    }
}

impl Drop for StreamMetricsGuard {
    fn drop(&mut self) {
        self.record_once("cancel");
    }
}

pub const fn store_gateway_blocks_read_operation() -> Operation {
    Operation::new(&[InstanceState::Active], &[InstanceState::Joining])
}

#[derive(Clone, Debug)]
pub struct StoreGatewayClientConfig {
    pub grpc: mimir_proto::grpcclient::Config,
    pub health_check_grace_period: Duration,
}

impl Default for StoreGatewayClientConfig {
    fn default() -> Self {
        Self {
            grpc: mimir_proto::grpcclient::Config::default(),
            health_check_grace_period: Duration::ZERO,
        }
    }
}

#[derive(Clone)]
pub struct RequestInvalidClusterValidationLabels {
    pub counter: CounterVec,
    pub cluster_label: String,
    pub logger: Option<Arc<dyn Logger>>,
}

impl RequestInvalidClusterValidationLabels {
    pub fn report(&self, msg: &str, method: &str) {
        if let Some(logger) = &self.logger {
            logger.log(
                LogLevel::Warn,
                &[
                    ("msg", msg),
                    ("method", method),
                    ("cluster_validation_label", self.cluster_label.as_str()),
                ],
            );
        }
        self.counter.with_label_values(&[method]).inc();
    }
}

pub fn new_request_invalid_cluster_validation_labels_total_counter(
    registry: Option<&Registry>,
    client: &str,
    protocol: &str,
) -> CounterVec {
    let counter = CounterVec::new(
        Opts::new(
            INVALID_CLUSTER_VALIDATION_METRIC,
            "Number of requests with invalid cluster validation label.",
        )
        .const_label("client", client)
        .const_label("protocol", protocol),
        &["method"],
    );
    match counter {
        Ok(counter) => {
            if let Some(registry) = registry {
                let _ = registry.register(Box::new(counter.clone()));
            }
            counter
        }
        Err(err) => panic!("invalid metric {INVALID_CLUSTER_VALIDATION_METRIC}: {err}"),
    }
}

#[derive(Clone)]
pub struct StoreGatewayClientFactory {
    pub request_duration: prometheus::HistogramVec,
    pub invalid_cluster_validation: RequestInvalidClusterValidationLabels,
    pub transferred_bytes: CounterVec,
    pub client_cfg: mimir_proto::grpcclient::Config,
}

impl StoreGatewayClientFactory {
    pub fn from_instance(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn BlocksStoreClient>, String> {
        let endpoint = crate::grpc_client::endpoint(&instance.addr, &self.client_cfg)?
            .connect_timeout(self.client_cfg.connect_timeout);
        let channel = endpoint.connect_lazy();
        let transferred_bytes = self
            .transferred_bytes
            .with_label_values(&[instance.zone.as_str()]);
        let store = StoreGatewayGrpcClient::new(
            GrpcCompressionChannel::new(
                ByteCountingService {
                    inner: channel.clone(),
                    transferred_bytes: transferred_bytes.clone(),
                },
                &self.client_cfg.grpc_compression,
                self.client_cfg.max_recv_msg_size,
                self.client_cfg.max_send_msg_size,
            ),
            self.client_cfg.cluster_validation_label.clone(),
            self.invalid_cluster_validation.clone(),
        );
        let client = StoreGatewayClient {
            inner: store,
            conn: channel,
            instance: instance.clone(),
            request_duration: self.request_duration.clone(),
            transferred_bytes,
        };
        Ok(Arc::new(client))
    }
}

pub fn new_store_gateway_client_factory(
    client_cfg: mimir_proto::grpcclient::Config,
    registry: Option<&Registry>,
    logger: Option<Arc<dyn Logger>>,
) -> StoreGatewayClientFactory {
    let request_duration = prometheus::HistogramVec::new(
        HistogramOpts::new(
            CLIENT_REQUEST_DURATION_METRIC,
            "Time spent executing requests to the store-gateway.",
        )
        .buckets(prometheus::exponential_buckets(0.008, 4.0, 7).unwrap_or_default())
        .const_label("client", "querier"),
        &["operation", "status_code"],
    );
    let request_duration = match request_duration {
        Ok(histogram) => {
            if let Some(registry) = registry {
                let _ = registry.register(Box::new(histogram.clone()));
            }
            histogram
        }
        Err(err) => panic!("invalid metric {CLIENT_REQUEST_DURATION_METRIC}: {err}"),
    };

    let transferred_bytes = CounterVec::new(
        Opts::new(
            CLIENT_TRANSFERRED_BYTES_METRIC,
            "Total bytes transferred to/from the store-gateway.",
        ),
        &["store_gateway_zone"],
    );
    let transferred_bytes = match transferred_bytes {
        Ok(counter) => {
            if let Some(registry) = registry {
                let _ = registry.register(Box::new(counter.clone()));
            }
            counter
        }
        Err(err) => panic!("invalid metric {CLIENT_TRANSFERRED_BYTES_METRIC}: {err}"),
    };

    let invalid_cluster_validation = RequestInvalidClusterValidationLabels {
        counter: new_request_invalid_cluster_validation_labels_total_counter(
            registry,
            "store-gateway",
            "grpc",
        ),
        cluster_label: client_cfg.cluster_validation_label.clone(),
        logger,
    };

    StoreGatewayClientFactory {
        request_duration,
        invalid_cluster_validation,
        transferred_bytes,
        client_cfg,
    }
}

/// gRPC wire-byte accounting, ported from `grpcstats.NewDataTransferStatsHandler`.
///
/// Go's gRPC stats handler observes the wire length of every payload sent and
/// received by the client. We wrap the transport service so each HTTP/2 DATA
/// frame contributes its payload length to the same Prometheus counter.
#[derive(Clone)]
pub struct ByteCountingService<S> {
    inner: S,
    transferred_bytes: Counter,
}

impl<S, B> Service<http::Request<tonic::body::BoxBody>> for ByteCountingService<S>
where
    S: Service<http::Request<tonic::body::BoxBody>, Response = http::Response<B>>,
    S::Future: Future<Output = Result<http::Response<B>, S::Error>> + Send + 'static,
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send,
{
    type Response = http::Response<UnsyncBoxBody<Bytes, B::Error>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let request_counter = self.transferred_bytes.clone();
        let request = request.map(|body| {
            body.map_frame(move |frame| {
                if let Some(data) = frame.data_ref() {
                    request_counter.inc_by(data.remaining() as f64);
                }
                frame
            })
            .boxed_unsync()
        });
        let response_counter = self.transferred_bytes.clone();
        let future = self.inner.call(request);
        Box::pin(async move {
            let response = future.await?;
            let (parts, body) = response.into_parts();
            let body = body
                .map_frame(move |frame| {
                    if let Some(data) = frame.data_ref() {
                        response_counter.inc_by(data.remaining() as f64);
                    }
                    frame
                })
                .boxed_unsync();
            Ok(http::Response::from_parts(parts, body))
        })
    }
}

#[derive(Clone)]
pub struct StoreGatewayClient {
    inner: StoreGatewayGrpcClient,
    pub conn: Channel,
    pub instance: InstanceDesc,
    pub request_duration: prometheus::HistogramVec,
    pub transferred_bytes: Counter,
}

fn outgoing_metadata(context: &StoreGatewayRequestContext) -> tonic::metadata::MetadataMap {
    let mut metadata = tonic::metadata::MetadataMap::new();
    if let Some(tenant_id) = context.tenant_id.as_deref().filter(|value| !value.is_empty()) {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(tenant_id) {
            metadata.insert(mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME, value.clone());
            metadata.insert(GRPC_CONTEXT_METADATA_TENANT_ID, value);
        }
    }
    if let Some(updated_at) = context.bucket_index_updated_at {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(updated_at.to_string()) {
            metadata.insert(GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT, value);
        }
    }
    metadata
}

fn outgoing_unary_metadata(
    context: &StoreGatewayRequestContext,
    cluster_validation_label: &str,
) -> tonic::metadata::MetadataMap {
    let mut metadata = outgoing_metadata(context);
    if !cluster_validation_label.is_empty() {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(cluster_validation_label) {
            metadata.insert(METADATA_CLUSTER_VALIDATION_LABEL_KEY, value);
        }
    }
    metadata
}

fn is_invalid_cluster_label(status: &Status) -> bool {
    use mimir_proto::grpcutilpb::{
        decode_status_details, unpack_any, ErrorCause, ErrorDetails,
        GRPCUTIL_ERROR_DETAILS_TYPE_URL,
    };
    let Ok(decoded) = decode_status_details(status) else {
        return false;
    };
    let [detail] = decoded.details.as_slice() else {
        return false;
    };
    unpack_any::<ErrorDetails>(detail, GRPCUTIL_ERROR_DETAILS_TYPE_URL)
        .and_then(Result::ok)
        .is_some_and(|details| details.cause == ErrorCause::WrongClusterValidationLabel as i32)
}

impl StoreGatewayClient {
    fn record(&self, operation: &str, started: Instant, err: Option<&Status>) {
        self.request_duration
            .with_label_values(&[operation, &status_code_label(err)])
            .observe(started.elapsed().as_secs_f64());
        let _ = &self.transferred_bytes;
    }

    fn stream_guard(&self, operation: &'static str, started: Instant) -> StreamMetricsGuard {
        StreamMetricsGuard::new(self.request_duration.clone(), operation, started)
    }

    pub async fn series_with_metrics(
        &self,
        request: SeriesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SeriesResponse>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard(SERIES_OPERATION, Instant::now());
        match inner.series(request, context).await {
            Ok(response) => Ok((response, Some(guard))),
            Err(status) => {
                guard.finish_err(&status);
                Err(status)
            }
        }
    }

    pub async fn search_label_names_with_metrics(
        &self,
        request: SearchLabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        let mut inner = self.inner.clone();
        let started = Instant::now();
        match inner.search_label_names(request, context).await {
            Ok(response) => Ok((
                response,
                Some(self.stream_guard(SEARCH_LABEL_NAMES_OPERATION, started)),
            )),
            Err(status) => {
                self.record(SEARCH_LABEL_NAMES_OPERATION, started, Some(&status));
                Err(status)
            }
        }
    }

    pub async fn search_label_values_with_metrics(
        &self,
        request: SearchLabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        let mut inner = self.inner.clone();
        let started = Instant::now();
        match inner.search_label_values(request, context).await {
            Ok(response) => Ok((
                response,
                Some(self.stream_guard(SEARCH_LABEL_VALUES_OPERATION, started)),
            )),
            Err(status) => {
                self.record(SEARCH_LABEL_VALUES_OPERATION, started, Some(&status));
                Err(status)
            }
        }
    }

    pub async fn series(
        &self,
        request: SeriesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
        let mut inner = self.inner.clone();
        let started = Instant::now();
        let result = inner.series(request, context).await;
        self.record(
            "/gatewaypb.StoreGateway/Series",
            started,
            result.as_ref().err(),
        );
        result
    }

    pub async fn label_names(
        &self,
        request: LabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status> {
        let mut inner = self.inner.clone();
        let started = Instant::now();
        let result = inner.label_names(request, context).await;
        self.record(
            "/gatewaypb.StoreGateway/LabelNames",
            started,
            result.as_ref().err(),
        );
        result
    }

    pub async fn label_values(
        &self,
        request: LabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, Status> {
        let mut inner = self.inner.clone();
        let started = Instant::now();
        let result = inner.label_values(request, context).await;
        self.record(
            "/gatewaypb.StoreGateway/LabelValues",
            started,
            result.as_ref().err(),
        );
        result
    }

    pub async fn search_label_names(
        &self,
        request: SearchLabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let mut inner = self.inner.clone();
        let started = Instant::now();
        let result = inner.search_label_names(request, context).await;
        self.record(
            "/gatewaypb.StoreGateway/SearchLabelNames",
            started,
            result.as_ref().err(),
        );
        result
    }

    pub async fn search_label_values(
        &self,
        request: SearchLabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let mut inner = self.inner.clone();
        let started = Instant::now();
        let result = inner.search_label_values(request, context).await;
        self.record(
            "/gatewaypb.StoreGateway/SearchLabelValues",
            started,
            result.as_ref().err(),
        );
        result
    }
}

impl std::fmt::Display for StoreGatewayClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.remote_address())
    }
}

#[async_trait]
pub trait BlocksStoreClient: Send + Sync {
    async fn series(
        &self,
        request: SeriesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status>;
    async fn label_names(
        &self,
        request: LabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status>;
    async fn label_values(
        &self,
        request: LabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, Status>;
    async fn search_label_names(
        &self,
        request: SearchLabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status>;
    async fn search_label_values(
        &self,
        request: SearchLabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status>;
    /// Like `series`, additionally returning a guard that records the full-stream duration
    /// when the stream finishes or is dropped.
    async fn series_with_metrics(
        &self,
        request: SeriesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SeriesResponse>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        self.series(request, context)
            .await
            .map(|response| (response, None))
    }
    async fn search_label_names_with_metrics(
        &self,
        request: SearchLabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        self.search_label_names(request, context)
            .await
            .map(|response| (response, None))
    }
    async fn search_label_values_with_metrics(
        &self,
        request: SearchLabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        self.search_label_values(request, context)
            .await
            .map(|response| (response, None))
    }
    fn remote_address(&self) -> String;
    fn remote_zone(&self) -> String;
}

#[async_trait]
impl BlocksStoreClient for StoreGatewayClient {
    async fn series_with_metrics(
        &self,
        request: SeriesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SeriesResponse>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        StoreGatewayClient::series_with_metrics(self, request, &context).await
    }

    async fn search_label_names_with_metrics(
        &self,
        request: SearchLabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        StoreGatewayClient::search_label_names_with_metrics(self, request, &context).await
    }

    async fn search_label_values_with_metrics(
        &self,
        request: SearchLabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        StoreGatewayClient::search_label_values_with_metrics(self, request, &context).await
    }

    async fn series(
        &self,
        request: SeriesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
        StoreGatewayClient::series(self, request, &context).await
    }

    async fn label_names(
        &self,
        request: LabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status> {
        StoreGatewayClient::label_names(self, request, &context).await
    }

    async fn label_values(
        &self,
        request: LabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, Status> {
        StoreGatewayClient::label_values(self, request, &context).await
    }

    async fn search_label_names(
        &self,
        request: SearchLabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        StoreGatewayClient::search_label_names(self, request, &context).await
    }

    async fn search_label_values(
        &self,
        request: SearchLabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        StoreGatewayClient::search_label_values(self, request, &context).await
    }

    fn remote_address(&self) -> String {
        self.instance.addr.clone()
    }

    fn remote_zone(&self) -> String {
        self.instance.zone.clone()
    }
}

pub struct StoreGatewayClientPool {
    inner: Arc<ManagedBasicService>,
    discovery: Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync>,
    factory: StoreGatewayClientFactory,
    clients: Arc<parking_lot::Mutex<HashMap<String, Arc<dyn BlocksStoreClient>>>>,
    clients_count: Gauge,
}

impl StoreGatewayClientPool {
    pub fn new(
        discovery: Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync>,
        factory: StoreGatewayClientFactory,
        registry: Option<&Registry>,
    ) -> Self {
        let clients_count = Gauge::with_opts(
            Opts::new(
                CLIENTS_METRIC,
                "The current number of store-gateway clients in the pool.",
            )
            .const_label("client", "querier"),
        );
        let clients_count = match clients_count {
            Ok(gauge) => {
                if let Some(registry) = registry {
                    let _ = registry.register(Box::new(gauge.clone()));
                }
                gauge
            }
            Err(err) => panic!("invalid metric {CLIENTS_METRIC}: {err}"),
        };
        let clients: Arc<parking_lot::Mutex<HashMap<String, Arc<dyn BlocksStoreClient>>>> =
            Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let mut pool = Self {
            inner: ManagedBasicService::new(None, None, None),
            discovery,
            factory,
            clients: Arc::clone(&clients),
            clients_count: clients_count.clone(),
        };
        let iter_clients = Arc::clone(&clients);
        let iter_discovery = Arc::clone(&pool.discovery);
        let iter_gauge = clients_count;
        pool.inner = timer_service(
            Duration::from_secs(10),
            None,
            move |_ctx| {
                let clients = Arc::clone(&iter_clients);
                let discovery = Arc::clone(&iter_discovery);
                let gauge = iter_gauge.clone();
                Box::pin(async move {
                    if let Ok(addrs) = discovery() {
                        let mut guard = clients.lock();
                        guard.retain(|addr, _| addrs.contains(addr));
                        gauge.set(guard.len() as f64);
                    }
                    Ok(())
                })
            },
            None,
        );
        pool
    }

    pub fn service(&self) -> Arc<ManagedBasicService> {
        Arc::clone(&self.inner)
    }

    pub fn get_client_for_instance(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn BlocksStoreClient>, String> {
        if let Some(client) = self.clients.lock().get(&instance.addr) {
            return Ok(Arc::clone(client));
        }
        let client = self.factory.from_instance(instance)?;
        let mut clients = self.clients.lock();
        if let Some(existing) = clients.get(&instance.addr) {
            return Ok(Arc::clone(existing));
        }
        clients.insert(instance.addr.clone(), Arc::clone(&client));
        self.clients_count.set(clients.len() as f64);
        Ok(client)
    }

    pub fn get_client_for(&self, addr: &str) -> Result<Arc<dyn BlocksStoreClient>, String> {
        self.get_client_for_instance(&InstanceDesc {
            addr: addr.to_string(),
            ..Default::default()
        })
    }

    pub fn remove_client_for(&self, addr: &str) {
        self.clients.lock().remove(addr);
        self.clients_count.set(self.clients.lock().len() as f64);
    }

    pub fn len(&self) -> usize {
        self.clients.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

pub fn new_store_gateway_client_pool(
    discovery: Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync>,
    client_config: StoreGatewayClientConfig,
    logger: Option<Arc<dyn Logger>>,
    registry: Option<&Registry>,
) -> StoreGatewayClientPool {
    let _ = client_config.health_check_grace_period;
    let factory = new_store_gateway_client_factory(client_config.grpc, registry, logger);
    StoreGatewayClientPool::new(discovery, factory, registry)
}

pub fn new_ring_service_discovery(
    ring: Arc<Ring>,
) -> Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync> {
    Arc::new(move || {
        let set = ring.get_all_healthy(REPORTING).map_err(|err| {
            if matches!(err, RingError::EmptyRing) {
                return String::new();
            }
            err.to_string()
        });
        match set {
            Ok(set) => Ok(set
                .instances
                .iter()
                .map(|instance| instance.addr.clone())
                .collect()),
            Err(err) if err.is_empty() => Ok(Vec::new()),
            Err(err) => Err(err),
        }
    })
}

#[cfg(test)]
mod outgoing_metadata_tests {
    use super::*;

    #[test]
    fn store_gateway_requests_carry_org_id_header_and_tenant_metadata() {
        let md = outgoing_metadata(&StoreGatewayRequestContext {
            tenant_id: Some("tenant-a".to_string()),
            bucket_index_updated_at: Some(1_700_000_000),
            cancellation: None,
        });
        assert_eq!(md.get("x-scope-orgid").and_then(|v| v.to_str().ok()), Some("tenant-a"));
        assert_eq!(md.get("__org_id__").and_then(|v| v.to_str().ok()), Some("tenant-a"));
        assert_eq!(
            md.get(GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT).and_then(|v| v.to_str().ok()),
            Some("1700000000")
        );

        let md = outgoing_metadata(&StoreGatewayRequestContext::default());
        assert!(md.get("x-scope-orgid").is_none());
        assert!(md.get("__org_id__").is_none());
    }
}
