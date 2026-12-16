#![allow(
    non_snake_case,
    dead_code,
    unused_imports,
    clippy::result_large_err,
    clippy::type_complexity
)]

//! Test helpers ported from pkg/scheduler/scheduler_test.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::frontendv2pb::frontend_for_querier_server::{
    FrontendForQuerier, FrontendForQuerierServer,
};
use mimir_proto::frontendv2pb::{
    QueryResultRequest, QueryResultResponse, QueryResultStreamRequest,
};
use mimir_proto::httpgrpcpb::{HttpRequest, HttpResponse};
use mimir_proto::schedulerpb::{FrontendToScheduler, SchedulerToFrontend, SchedulerToQuerier};
use mimir_scheduler::active_users::ActiveUsersCleanupService;
use mimir_scheduler::scheduler::{
    frontend_response_stream, querier_response_stream, ChannelFrontendLoopIo, Config, Scheduler,
};
use mimir_scheduler::scheduler_queue::Limits;
use mimir_scheduler::scheduler_request::{RequestContext, SchedulerRequest};
use prometheus::Registry;
use tokio::sync::mpsc;

pub const TEST_MAX_OUTSTANDING_PER_TENANT: usize = 5;

#[derive(Default)]
pub struct LogBuffer {
    inner: parking_lot::Mutex<Vec<u8>>,
}

impl LogBuffer {
    pub fn contents(&self) -> String {
        String::from_utf8_lossy(&self.inner.lock()).into_owned()
    }
}

impl Logger for LogBuffer {
    fn log(&self, level: LogLevel, kvs: &[(&str, &str)]) {
        let mut line = format!("level={} ", level.as_str());
        for (index, (key, value)) in kvs.iter().enumerate() {
            if index > 0 {
                line.push(' ');
            }
            let needs_quote = value.is_empty()
                || value
                    .chars()
                    .any(|c| c.is_whitespace() || c == '=' || c == '"');
            if needs_quote {
                line.push_str(&format!("{key}=\"{value}\""));
            } else {
                line.push_str(&format!("{key}={value}"));
            }
        }
        line.push('\n');
        self.inner.lock().extend_from_slice(line.as_bytes());
    }
}

pub struct TestLimits {
    pub queriers: i64,
}

impl Limits for TestLimits {
    fn max_queriers_per_user(&self, _user: &str) -> i64 {
        self.queriers
    }
}

pub struct TestScheduler {
    pub scheduler: Arc<Scheduler>,
    pub spans: Arc<parking_lot::Mutex<Vec<mimir_common::tracing::ExportedSpan>>>,
    pub registry: Option<Arc<Registry>>,
    server_task: Option<tokio::task::JoinHandle<()>>,
    channel: tonic::transport::Channel,
}

impl TestScheduler {
    pub fn stop(&self) {
        if let Some(task) = &self.server_task {
            task.abort();
        }
    }
}

impl Drop for TestScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

pub async fn setup_scheduler(
    registry: Option<Arc<Registry>>,
    opts: impl FnOnce(&mut Config),
) -> TestScheduler {
    setup_scheduler_with_logger(registry, Arc::new(NopLogger), opts).await
}

pub async fn setup_scheduler_with_logger(
    registry: Option<Arc<Registry>>,
    logger: Arc<dyn Logger>,
    opts: impl FnOnce(&mut Config),
) -> TestScheduler {
    setup_scheduler_with_transport(registry, logger, opts, None).await
}

pub async fn setup_scheduler_with_transport(
    registry: Option<Arc<Registry>>,
    logger: Arc<dyn Logger>,
    opts: impl FnOnce(&mut Config),
    server: Option<&mimir_config::ServerConfig>,
) -> TestScheduler {
    setup_scheduler_with_trace_recording(registry, logger, opts, server, true).await
}

pub async fn setup_scheduler_with_trace_recording(
    registry: Option<Arc<Registry>>,
    logger: Arc<dyn Logger>,
    opts: impl FnOnce(&mut Config),
    server: Option<&mimir_config::ServerConfig>,
    enabled: bool,
) -> TestScheduler {
    let mut cfg = Config {
        max_outstanding_per_tenant: TEST_MAX_OUTSTANDING_PER_TENANT,
        ..Config::default()
    };
    opts(&mut cfg);
    let spans = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let captured = spans.clone();
    let scheduler = Scheduler::new_with_tracing(
        cfg,
        Arc::new(TestLimits { queriers: 2 }),
        logger,
        registry.as_deref(),
        mimir_common::tracing::TracingRuntime {
            enabled,
            propagators: Default::default(),
            exporter: Some(Arc::new(move |span| captured.lock().push(span))),
            ..Default::default()
        },
    )
    .unwrap();
    mimir_common::services::start_and_await_running(
        mimir_common::services::ServiceContext::background(),
        scheduler.as_ref(),
    )
    .await
    .unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (frontend, querier) = match server {
        Some(cfg) => (
            mimir_scheduler::grpc::frontend_server_with_config(scheduler.clone(), cfg),
            mimir_scheduler::grpc::querier_server_with_config(scheduler.clone(), cfg),
        ),
        None => (
            mimir_scheduler::frontend_server(scheduler.clone()),
            mimir_scheduler::querier_server(scheduler.clone()),
        ),
    };
    let server_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(frontend)
            .add_service(querier)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    TestScheduler {
        scheduler,
        spans,
        registry,
        server_task: Some(server_task),
        channel,
    }
}

pub async fn setup_reservation_scheduler(opts: impl FnOnce(&mut Config)) -> TestScheduler {
    setup_scheduler(Some(Arc::new(Registry::new())), |cfg| {
        cfg.queue_reservation_enabled = true;
        opts(cfg);
    })
    .await
}

pub async fn setup_reservation_scheduler_with_logger(
    logger: Arc<dyn Logger>,
    opts: impl FnOnce(&mut Config),
) -> TestScheduler {
    setup_scheduler_with_logger(Some(Arc::new(Registry::new())), logger, |cfg| {
        cfg.queue_reservation_enabled = true;
        opts(cfg);
    })
    .await
}

pub struct FastCleanupScheduler {
    pub scheduler: Arc<Scheduler>,
    pub registry: Arc<Registry>,
    pub pause: Arc<parking_lot::Mutex<()>>,
    pub cleanups: Arc<AtomicUsize>,
    pub active_users: Arc<ActiveUsersCleanupService>,
}

pub async fn setup_fast_cleanup_scheduler(log: Arc<dyn Logger>) -> FastCleanupScheduler {
    let registry = Arc::new(Registry::new());
    let scheduler = Scheduler::new(
        Config {
            max_outstanding_per_tenant: TEST_MAX_OUTSTANDING_PER_TENANT,
            queue_reservation_enabled: true,
            queue_reservation_timeout: Duration::from_secs(3600),
            ..Config::default()
        },
        Arc::new(TestLimits { queriers: 2 }),
        log,
        Some(registry.as_ref()),
    )
    .unwrap();
    let pause = Arc::new(parking_lot::Mutex::new(()));
    let cleanups = Arc::new(AtomicUsize::new(0));
    let pause_for_cleanup = pause.clone();
    let cleanups_for_cleanup = cleanups.clone();
    let scheduler_for_cleanup = scheduler.clone();
    let active_users = ActiveUsersCleanupService::new(
        Duration::from_millis(10),
        Duration::from_millis(100),
        Arc::new(move |user| {
            let _guard = pause_for_cleanup.lock();
            if user == "test" {
                cleanups_for_cleanup.fetch_add(1, Ordering::AcqRel);
            }
            scheduler_for_cleanup.cleanup_metrics_for_inactive_user(&user);
        }),
    );
    scheduler.set_active_users(active_users.clone());
    mimir_common::services::start_and_await_running(
        mimir_common::services::ServiceContext::background(),
        active_users.as_ref(),
    )
    .await
    .unwrap();
    mimir_common::services::start_and_await_running(
        mimir_common::services::ServiceContext::background(),
        scheduler.as_ref(),
    )
    .await
    .unwrap();
    FastCleanupScheduler {
        scheduler,
        registry,
        pause,
        cleanups,
        active_users,
    }
}

pub fn cleanup_count(cleanups: &AtomicUsize) -> usize {
    cleanups.load(Ordering::Acquire)
}

pub fn metric_exists(registry: &Registry, name: &str, labels: &[(&str, &str)]) -> bool {
    let Some(family) = metric_family(registry, name) else {
        return false;
    };
    family.get_metric().iter().any(|metric| {
        labels.iter().all(|(key, value)| {
            metric
                .get_label()
                .iter()
                .any(|pair| pair.get_name() == *key && pair.get_value() == *value)
        })
    })
}

pub struct FrontendLoop {
    tx: mpsc::Sender<FrontendToScheduler>,
    rx: tonic::Streaming<SchedulerToFrontend>,
}

impl FrontendLoop {
    pub async fn send(&self, msg: FrontendToScheduler) -> Result<(), tonic::Status> {
        self.tx
            .send(msg)
            .await
            .map_err(|_| tonic::Status::unavailable("closed"))
    }

    pub async fn recv(&mut self) -> Result<SchedulerToFrontend, tonic::Status> {
        self.rx
            .message()
            .await?
            .ok_or_else(|| tonic::Status::unavailable("closed"))
    }

    pub async fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Option<Result<SchedulerToFrontend, tonic::Status>> {
        tokio::time::timeout(timeout, self.rx.message())
            .await
            .ok()
            .map(|result| {
                result.map(|message| {
                    message.unwrap_or_else(|| SchedulerToFrontend {
                        status: mimir_proto::schedulerpb::SchedulerToFrontendStatus::ERROR as i32,
                        error: "closed".to_string(),
                        queue_reservation_supported: false,
                    })
                })
            })
    }

    pub async fn close_and_exhaust(self) {
        drop(self.tx);
    }
}

pub struct QuerierLoop {
    tx: mpsc::Sender<mimir_proto::schedulerpb::QuerierToScheduler>,
    rx: tonic::Streaming<SchedulerToQuerier>,
}

impl QuerierLoop {
    pub async fn send(
        &self,
        msg: mimir_proto::schedulerpb::QuerierToScheduler,
    ) -> Result<(), tonic::Status> {
        self.tx
            .send(msg)
            .await
            .map_err(|_| tonic::Status::unavailable("closed"))
    }

    pub async fn recv(&mut self) -> Result<SchedulerToQuerier, tonic::Status> {
        self.rx
            .message()
            .await?
            .ok_or_else(|| tonic::Status::unavailable("closed"))
    }

    pub async fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Option<Result<SchedulerToQuerier, tonic::Status>> {
        tokio::time::timeout(timeout, self.rx.message())
            .await
            .ok()
            .map(|result| result.map(|message| message.unwrap_or_else(SchedulerToQuerier::default)))
    }

    pub async fn close_and_exhaust(self) {
        drop(self.tx);
    }
}

pub async fn init_frontend_loop(
    scheduler: &TestScheduler,
    frontend_addr: &str,
) -> (FrontendLoop, SchedulerToFrontend) {
    let mut client =
        mimir_proto::schedulerpb::scheduler_for_frontend_client::SchedulerForFrontendClient::new(
            scheduler.channel.clone(),
        );
    let (tx, rx) = mpsc::channel(16);
    let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
    let response = client.frontend_loop(outbound).await.unwrap().into_inner();
    let mut frontend = FrontendLoop { tx, rx: response };
    frontend
        .send(FrontendToScheduler {
            r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::INIT as i32,
            frontend_address: frontend_addr.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let init = frontend.recv().await.unwrap();
    (frontend, init)
}

pub async fn init_querier_loop(scheduler: &TestScheduler, querier_id: &str) -> QuerierLoop {
    let mut client =
        mimir_proto::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient::new(
            scheduler.channel.clone(),
        );
    let (tx, rx) = mpsc::channel(16);
    let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
    let response = client.querier_loop(outbound).await.unwrap().into_inner();
    let querier = QuerierLoop { tx, rx: response };
    querier
        .send(mimir_proto::schedulerpb::QuerierToScheduler {
            querier_id: querier_id.to_string(),
        })
        .await
        .unwrap();
    querier
}

pub fn enqueue_message(query_id: u64, user: &str, request: HttpRequest) -> FrontendToScheduler {
    FrontendToScheduler {
        r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::ENQUEUE as i32,
        query_id,
        user_id: user.to_string(),
        stats_enabled: true,
        payload: Some(
            mimir_proto::schedulerpb::frontend_to_scheduler::Payload::HttpRequest(request),
        ),
        ..Default::default()
    }
}

pub fn protobuf_enqueue_message(
    query_id: u64,
    user: &str,
    request: mimir_proto::schedulerpb::ProtobufRequest,
) -> FrontendToScheduler {
    FrontendToScheduler {
        r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::ENQUEUE as i32,
        query_id,
        user_id: user.to_string(),
        stats_enabled: true,
        payload: Some(
            mimir_proto::schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(request),
        ),
        ..Default::default()
    }
}

pub fn reserve_message(reservation_id: &str, user: &str, slots: usize) -> FrontendToScheduler {
    FrontendToScheduler {
        r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::RESERVE as i32,
        reservation_id: reservation_id.to_string(),
        user_id: user.to_string(),
        slots: slots as u64,
        ..Default::default()
    }
}

pub fn complete_message(reservation_id: &str) -> FrontendToScheduler {
    FrontendToScheduler {
        r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::COMPLETE_RESERVATION as i32,
        reservation_id: reservation_id.to_string(),
        ..Default::default()
    }
}

pub fn abort_message(reservation_id: &str) -> FrontendToScheduler {
    FrontendToScheduler {
        r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::CANCEL as i32,
        query_id: 0,
        reservation_id: reservation_id.to_string(),
        ..Default::default()
    }
}

pub fn reserved_enqueue(reservation_id: &str, user: &str, query_id: u64) -> FrontendToScheduler {
    FrontendToScheduler {
        r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::ENQUEUE as i32,
        reservation_id: reservation_id.to_string(),
        user_id: user.to_string(),
        query_id,
        payload: Some(
            mimir_proto::schedulerpb::frontend_to_scheduler::Payload::HttpRequest(
                HttpRequest::default(),
            ),
        ),
        ..Default::default()
    }
}

pub async fn send_frontend_message(
    frontend: &mut FrontendLoop,
    msg: FrontendToScheduler,
) -> SchedulerToFrontend {
    frontend.send(msg).await.unwrap();
    let response = frontend.recv().await.unwrap();
    response
}

pub async fn recv_query_id(querier: &mut QuerierLoop) -> u64 {
    querier.recv().await.unwrap().query_id
}

pub async fn finish_query(querier: &mut QuerierLoop) {
    querier
        .send(mimir_proto::schedulerpb::QuerierToScheduler::default())
        .await
        .unwrap();
}

pub fn pending_request(scheduler: &Scheduler, query_id: u64) -> SchedulerRequest {
    pending_request_from(scheduler, "frontend-1", query_id)
}

pub fn pending_request_from(
    scheduler: &Scheduler,
    frontend_addr: &str,
    query_id: u64,
) -> SchedulerRequest {
    let key = mimir_scheduler::scheduler_request::RequestKey {
        frontend_addr: frontend_addr.to_string(),
        query_id,
    };
    scheduler.pending_request(&key).unwrap()
}

pub async fn wait_for_metric_value(
    registry: &prometheus::Registry,
    name: &str,
    labels: &[(&str, &str)],
    expected: f64,
) {
    let name = name.to_string();
    let labels: Vec<(String, String)> = labels
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    wait_until(Duration::from_secs(5), || {
        let refs: Vec<(&str, &str)> = labels
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        metric_value(registry, &name, &refs) == expected
    })
    .await;
}

pub fn is_pending(scheduler: &Scheduler, query_id: u64) -> bool {
    scheduler.is_pending(&mimir_scheduler::scheduler_request::RequestKey {
        frontend_addr: "frontend-1".to_string(),
        query_id,
    })
}

pub async fn verify_no_pending(scheduler: &Scheduler) {
    for _ in 0..200 {
        if scheduler.pending_request_count() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(0, scheduler.pending_request_count());
}

pub async fn drain_scheduler(scheduler: &Scheduler) {
    let pending: Vec<_> = scheduler
        .pending_requests_snapshot()
        .into_iter()
        .map(|req| req.key())
        .collect();
    for key in pending {
        scheduler.cancel_request_and_remove_from_pending(&key, "draining");
    }
    let conn = mimir_common::queue::ConsumerWorkerConn::new_unregistered(
        mimir_common::queue::consumer_connections::ConsumerContext::background(),
        "emptying-consumer",
    );
    let conn = scheduler
        .queue()
        .await_register_querier_worker_conn(conn)
        .await
        .unwrap();
    let mut index = mimir_common::queue::first_tenant();
    loop {
        if scheduler.queue().is_empty() {
            break;
        }
        let (_, next, result) = scheduler
            .queue()
            .await_request_for_querier(
                mimir_common::queue::consumer_connections::ConsumerWorkerDequeueRequest::new(
                    conn.clone(),
                    index,
                ),
            )
            .await;
        if result.is_err() {
            break;
        }
        index = next;
    }
    scheduler
        .queue()
        .submit_unregister_querier_worker_conn(conn);
}

pub fn metric_family(registry: &Registry, name: &str) -> Option<prometheus::proto::MetricFamily> {
    registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == name)
}

pub fn metric_value(registry: &Registry, name: &str, labels: &[(&str, &str)]) -> f64 {
    let Some(family) = metric_family(registry, name) else {
        return 0.0;
    };
    for metric in family.get_metric() {
        let mut matches = true;
        for (key, value) in labels {
            let found = metric
                .get_label()
                .iter()
                .any(|pair| pair.get_name() == *key && pair.get_value() == *value);
            if !found {
                matches = false;
                break;
            }
        }
        if matches {
            return match family.get_field_type() {
                prometheus::proto::MetricType::COUNTER => metric.get_counter().get_value(),
                prometheus::proto::MetricType::GAUGE => metric.get_gauge().get_value(),
                _ => 0.0,
            };
        }
    }
    0.0
}

pub fn metric_count(registry: &Registry, name: &str) -> usize {
    metric_family(registry, name)
        .map(|family| family.get_metric().len())
        .unwrap_or(0)
}

pub fn summary_sample_count(registry: &Registry, name: &str) -> u64 {
    let family = metric_family(registry, name).unwrap();
    family
        .get_metric()
        .iter()
        .map(|metric| metric.get_summary().get_sample_count())
        .sum()
}

pub struct NopLogger;

impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

pub fn unix_millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[allow(dead_code)]
pub fn custom_active_users(
    cleanup_interval: Duration,
    inactive_timeout: Duration,
    cleanup: Arc<dyn Fn(String) + Send + Sync>,
) -> Arc<ActiveUsersCleanupService> {
    ActiveUsersCleanupService::new(cleanup_interval, inactive_timeout, cleanup)
}

#[allow(dead_code)]
pub type ReservationKey = mimir_common::queue::ReservationKey;

#[allow(dead_code)]
pub fn request_context_with_cause(cause: &str) -> RequestContext {
    let ctx = RequestContext::new();
    ctx.cancel(cause.to_string());
    ctx
}

#[allow(dead_code)]
pub fn frontend_io_pair() -> (
    ChannelFrontendLoopIo,
    mpsc::UnboundedReceiver<Result<SchedulerToFrontend, tonic::Status>>,
) {
    let (_tx, rx): (
        mpsc::UnboundedSender<Result<SchedulerToFrontend, tonic::Status>>,
        mpsc::UnboundedReceiver<Result<SchedulerToFrontend, tonic::Status>>,
    ) = mpsc::unbounded_channel();
    let (incoming_tx, incoming_rx) = mpsc::unbounded_channel::<FrontendToScheduler>();
    drop(incoming_tx);
    let incoming = tokio_stream::wrappers::UnboundedReceiverStream::new(incoming_rx);
    let _ = incoming;
    let (_stream_tx, stream_rx) = mpsc::unbounded_channel::<FrontendToScheduler>();
    let stream = tokio_stream::wrappers::UnboundedReceiverStream::new(stream_rx);
    let _ = stream;
    let _ = rx;
    let _ = frontend_response_stream;
    let _ = querier_response_stream;
    let _ = HashMap::<String, String>::new();
    panic!("unused test helper")
}

pub struct FrontendMock {
    pub address: String,
    http_responses: Arc<parking_lot::Mutex<HashMap<u64, HttpResponse>>>,
    grpc_responses: Arc<parking_lot::Mutex<HashMap<u64, Vec<QueryResultStreamRequest>>>>,
    server_task: tokio::task::JoinHandle<()>,
}

impl FrontendMock {
    pub async fn start() -> Self {
        let http_responses = Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let grpc_responses = Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let mock = MockFrontend {
            http_responses: http_responses.clone(),
            grpc_responses: grpc_responses.clone(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(FrontendForQuerierServer::from_arc(Arc::new(mock)))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await;
        });
        Self {
            address,
            http_responses,
            grpc_responses,
            server_task,
        }
    }

    pub fn http_response(&self, query_id: u64) -> Option<HttpResponse> {
        self.http_responses.lock().get(&query_id).cloned()
    }

    pub fn grpc_response(&self, query_id: u64) -> Option<Vec<QueryResultStreamRequest>> {
        self.grpc_responses.lock().get(&query_id).cloned()
    }
}

impl Drop for FrontendMock {
    fn drop(&mut self) {
        self.server_task.abort();
    }
}

struct MockFrontend {
    http_responses: Arc<parking_lot::Mutex<HashMap<u64, HttpResponse>>>,
    grpc_responses: Arc<parking_lot::Mutex<HashMap<u64, Vec<QueryResultStreamRequest>>>>,
}

#[async_trait::async_trait]
impl FrontendForQuerier for MockFrontend {
    async fn query_result(
        &self,
        request: tonic::Request<QueryResultRequest>,
    ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        let request = request.into_inner();
        let response = request.http_response.unwrap_or_default();
        self.http_responses
            .lock()
            .insert(request.query_id, response);
        Ok(tonic::Response::new(QueryResultResponse {}))
    }

    async fn query_result_stream(
        &self,
        request: tonic::Request<tonic::Streaming<QueryResultStreamRequest>>,
    ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        let mut stream = request.into_inner();
        let mut messages = Vec::new();
        let mut query_id = 0;
        while let Some(message) = stream.message().await? {
            query_id = message.query_id;
            messages.push(message);
        }
        self.grpc_responses.lock().insert(query_id, messages);
        Ok(tonic::Response::new(QueryResultResponse {}))
    }
}

struct RejectingFrontend {
    error: tonic::Status,
}

#[async_trait::async_trait]
impl FrontendForQuerier for RejectingFrontend {
    async fn query_result(
        &self,
        _request: tonic::Request<QueryResultRequest>,
    ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        Err(self.error.clone())
    }

    async fn query_result_stream(
        &self,
        request: tonic::Request<tonic::Streaming<QueryResultStreamRequest>>,
    ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        let mut stream = request.into_inner();
        let _ = stream.message().await?;
        Err(self.error.clone())
    }
}

pub async fn start_rejecting_frontend(error: tonic::Status) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(FrontendForQuerierServer::from_arc(Arc::new(
                RejectingFrontend { error },
            )))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });
    address
}

pub async fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(predicate(), "condition was not met within {timeout:?}");
}

pub async fn wait_until_async<F, Fut>(timeout: Duration, mut predicate: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if predicate().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        predicate().await,
        "condition was not met within {timeout:?}"
    );
}

pub fn histogram_sample_count(registry: &Registry, name: &str) -> u64 {
    metric_family(registry, name)
        .map(|family| {
            family
                .get_metric()
                .iter()
                .map(|metric| metric.get_histogram().get_sample_count())
                .sum()
        })
        .unwrap_or(0)
}
