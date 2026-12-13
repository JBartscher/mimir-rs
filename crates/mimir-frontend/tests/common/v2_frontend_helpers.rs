use std::collections::VecDeque;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use mimir_frontend::v2::frontend::{
    context_with_parallelism_limiter, context_with_user, Config, Frontend, FrontendError,
    RequestContext, ENQUEUE_OUTCOME_CANCELLED, ENQUEUE_OUTCOME_ENQUEUED,
    ENQUEUE_OUTCOME_INVALID_REQUEST, ENQUEUE_OUTCOME_RESERVATION_LOST,
    ENQUEUE_OUTCOME_RESERVATION_TIMED_OUT, ENQUEUE_OUTCOME_RETRIES_EXHAUSTED,
    ENQUEUE_OUTCOME_SCHEDULER_ERROR, ENQUEUE_OUTCOME_TOO_MANY_REQUESTS,
};
include!("remoteexec_messages.rs");
use mimir_proto::frontendv2pb::QueryResultRequest;
use mimir_proto::httpgrpcpb::{HttpRequest, HttpResponse};
use mimir_proto::querierpb::EvaluateQueryRequest;
use mimir_proto::schedulerpb::scheduler_for_frontend_server::{
    SchedulerForFrontend, SchedulerForFrontendServer,
};
use mimir_proto::schedulerpb::{
    FrontendToScheduler, FrontendToSchedulerType, SchedulerToFrontend, SchedulerToFrontendStatus,
};
use mimir_proto::statspb::SafeStats;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};

const USER: &str = "test";
const RANGE_URL: &str = "/api/v1/query_range?start=946684800&end=946771200&step=60&query=up{}";

type ReplyFn = dyn Fn(Arc<Frontend>, &FrontendToScheduler) -> SchedulerToFrontend + Send + Sync;

struct SchedulerState {
    frontend: Mutex<Option<Arc<Frontend>>>,
    messages: Mutex<Vec<FrontendToScheduler>>,
    reply: Arc<ReplyFn>,
    supported: AtomicBool,
    connections: AtomicUsize,
    init_received: AtomicBool,
    responses_sent_before_init: AtomicUsize,
}

impl SchedulerState {
    fn new(
        reply: Arc<ReplyFn>,
        supported: bool,
    ) -> Self {
        Self {
            frontend: Mutex::new(None),
            messages: Mutex::new(Vec::new()),
            reply,
            supported: AtomicBool::new(supported),
            connections: AtomicUsize::new(0),
            init_received: AtomicBool::new(false),
            responses_sent_before_init: AtomicUsize::new(0),
        }
    }
}

struct SchedulerSvc {
    state: Arc<SchedulerState>,
}

#[tonic::async_trait]
impl SchedulerForFrontend for SchedulerSvc {
    type FrontendLoopStream = ReceiverStream<Result<SchedulerToFrontend, tonic::Status>>;

    async fn frontend_loop(
        &self,
        request: tonic::Request<tonic::Streaming<FrontendToScheduler>>,
    ) -> Result<tonic::Response<Self::FrontendLoopStream>, tonic::Status> {
        let mut inbound = request.into_inner();
        self.state.connections.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = mpsc::channel(64);
        let state = self.state.clone();
        tokio::spawn(async move {
            while let Ok(Some(msg)) = inbound.message().await {
                let is_init = msg.r#type == FrontendToSchedulerType::INIT as i32;
                if is_init {
                    state.init_received.store(true, Ordering::Release);
                } else if !state.init_received.load(Ordering::Acquire) {
                    state
                        .responses_sent_before_init
                        .fetch_add(1, Ordering::AcqRel);
                }
                state.messages.lock().push(msg.clone());
                let mut reply = if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
                    match state.frontend.lock().clone() {
                        Some(frontend) => (state.reply)(frontend, &msg),
                        None => SchedulerToFrontend {
                            status: SchedulerToFrontendStatus::OK as i32,
                            ..Default::default()
                        },
                    }
                } else {
                    SchedulerToFrontend {
                        status: SchedulerToFrontendStatus::OK as i32,
                        ..Default::default()
                    }
                };
                if msg.r#type == FrontendToSchedulerType::INIT as i32 {
                    reply.status = SchedulerToFrontendStatus::OK as i32;
                    reply.queue_reservation_supported = state.supported.load(Ordering::Acquire);
                }
                if tx.send(Ok(reply)).await.is_err() {
                    break;
                }
            }
        });
        Ok(tonic::Response::new(ReceiverStream::new(rx)))
    }
}

struct TestFrontend {
    frontend: Arc<Frontend>,
    states: Vec<Arc<SchedulerState>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for TestFrontend {
    fn drop(&mut self) {
        self.frontend.scheduler_workers().stop_all();
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn wait_for(what: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !what() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition did not become true");
}

fn test_limits(_: &str) -> Duration {
    Duration::from_secs(13 * 3600)
}

async fn setup_with_schedulers(
    supported: &[bool],
    concurrency: usize,
    reply: Arc<ReplyFn>,
    registry: Option<&prometheus::Registry>,
    mutate: impl FnOnce(&mut Config),
) -> TestFrontend {
    let mut states = Vec::new();
    let mut tasks = Vec::new();
    let mut addresses = Vec::new();
    for supported in supported {
        let (addr, state, task) = start_scheduler(*supported, reply.clone()).await;
        addresses.push(addr.to_string());
        states.push(state);
        tasks.push(task);
    }
    let mut cfg = Config {
        scheduler_address: addresses[0].clone(),
        worker_concurrency: concurrency,
        query_store_after: Duration::from_secs(12 * 3600),
        look_back_delta: Duration::from_secs(300),
        ..Config::default()
    };
    mutate(&mut cfg);
    let frontend = Frontend::new(cfg, Arc::new(test_limits), registry).expect("frontend");
    for state in &states {
        *state.frontend.lock() = Some(frontend.clone());
    }
    frontend
        .start_and_await_running()
        .await
        .expect("start frontend");
    for address in addresses.iter().skip(1) {
        frontend.scheduler_workers().add_scheduler(address);
    }
    for state in &states {
        let state = state.clone();
        wait_for(move || !state.messages.lock().is_empty()).await;
    }
    TestFrontend {
        frontend,
        states,
        tasks,
    }
}
async fn start_scheduler(
    supported: bool,
    reply: Arc<ReplyFn>,
) -> (SocketAddr, Arc<SchedulerState>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind scheduler");
    let addr = listener.local_addr().expect("scheduler address");
    let state = Arc::new(SchedulerState::new(reply, supported));
    let svc = SchedulerSvc {
        state: state.clone(),
    };
    let task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(SchedulerForFrontendServer::new(svc))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (addr, state, task)
}

async fn setup(
    supported: bool,
    reply: Arc<ReplyFn>,
    registry: Option<&prometheus::Registry>,
) -> TestFrontend {
    setup_with_schedulers(&[supported], 5, reply, registry, |_| {}).await
}

fn ok_reply() -> Arc<ReplyFn> {
    Arc::new(|_, _| SchedulerToFrontend {
        status: SchedulerToFrontendStatus::OK as i32,
        ..Default::default()
    })
}

fn status_reply(status: SchedulerToFrontendStatus) -> Arc<ReplyFn> {
    Arc::new(move |_, _| SchedulerToFrontend {
        status: status as i32,
        ..Default::default()
    })
}

fn http_request() -> HttpRequest {
    HttpRequest {
        method: "GET".to_string(),
        url: RANGE_URL.to_string(),
        ..Default::default()
    }
}

fn response_ctx() -> RequestContext {
    context_with_user(&RequestContext::background(), USER)
}

fn request_ctx() -> RequestContext {
    context_with_parallelism_limiter(
        &response_ctx(),
        Arc::new(mimir_frontend::querymiddleware::limits::ParallelismLimiter::new(usize::MAX)),
    )
}

fn spawn_http_response(
    frontend: Arc<Frontend>,
    user: &str,
    query_id: u64,
    response: HttpResponse,
    stats: Option<SafeStats>,
    delay: Duration,
) {
    let user = user.to_string();
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        let ctx = context_with_user(&RequestContext::background(), &user);
        let _ = frontend.query_result(
            &ctx,
            QueryResultRequest {
                query_id,
                http_response: Some(response),
                stats,
            },
        );
    });
}

fn with_query_id(
    mut message: mimir_proto::frontendv2pb::QueryResultStreamRequest,
    query_id: u64,
) -> mimir_proto::frontendv2pb::QueryResultStreamRequest {
    message.query_id = query_id;
    message
}

fn spawn_protobuf_response(
    frontend: Arc<Frontend>,
    user: &str,
    query_id: u64,
    messages: Vec<mimir_proto::frontendv2pb::QueryResultStreamRequest>,
) {
    let user = user.to_string();
    tokio::spawn(async move {
        let ctx = context_with_user(&RequestContext::background(), &user);
        let mut messages: VecDeque<_> = messages
            .into_iter()
            .map(|message| with_query_id(message, query_id))
            .collect();
        let Some(first) = messages.pop_front() else {
            return;
        };
        let Ok(req) = frontend
            .receive_first_stream_message(&ctx, Some(first.clone()))
            .await
        else {
            return;
        };
        let mut rest = messages;
        let _ = frontend
            .receive_result_for_protobuf_request(&req, first, || Ok(rest.pop_front()))
            .await;
    });
}

fn read_body(body: Option<Box<dyn Read + Send>>) -> Vec<u8> {
    let mut body = body.expect("response body");
    let mut bytes = Vec::new();
    body.read_to_end(&mut bytes).expect("read body");
    bytes
}

fn counter(frontend: &Frontend, outcome: &str) -> f64 {
    frontend
        .enqueue_requests()
        .with_label_values(&[outcome])
        .get()
}

fn expect_err_without_debug<T, E>(result: Result<T, E>, message: &str) -> E {
    match result {
        Ok(_) => panic!("{message}"),
        Err(err) => err,
    }
}

fn messages(state: &SchedulerState, typ: FrontendToSchedulerType) -> Vec<FrontendToScheduler> {
    state
        .messages
        .lock()
        .iter()
        .filter(|msg| msg.r#type == typ as i32)
        .cloned()
        .collect()
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestMain

fn first_string(message: &mimir_proto::frontendv2pb::QueryResultStreamRequest) -> String {
    match &message.data {
        Some(
            mimir_proto::frontendv2pb::query_result_stream_request::Data::EvaluateQueryResponse(
                response,
            ),
        ) => match &response.message {
            Some(mimir_proto::querierpb::evaluate_query_response::Message::StringValue(value)) => {
                value.value.clone()
            }
            _ => panic!("unexpected response message"),
        },
        _ => panic!("unexpected stream message"),
    }
}
