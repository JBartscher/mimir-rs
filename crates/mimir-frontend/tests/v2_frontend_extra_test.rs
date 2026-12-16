#![allow(clippy::unwrap_used)]
//! Ports pkg/frontend/v2/frontend_test.go to the public Rust frontend API.

use std::collections::VecDeque;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_frontend::v2::frontend::{
    context_with_parallelism_limiter, context_with_user, Config, Frontend, FrontendError,
    FrontendRequestPayload, RequestContext,
};
use mimir_frontend::v2::frontend_scheduler_adapter::{decode_any, FrontendToSchedulerAdapter};
include!("common/remoteexec_messages.rs");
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
    let state = Arc::new(SchedulerState {
        frontend: Mutex::new(None),
        messages: Mutex::new(Vec::new()),
        reply,
        supported: AtomicBool::new(supported),
        connections: AtomicUsize::new(0),
    });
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

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_ResponseSentTwice
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_httpgrpc_response_sent_twice() {
    let query_id = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let reply_query_id = query_id.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
        reply_query_id.store(msg.query_id, Ordering::SeqCst);
        for _ in 0..2 {
            spawn_http_response(
                frontend.clone(),
                USER,
                msg.query_id,
                HttpResponse {
                    code: 200,
                    body: b"all fine here".to_vec().into(),
                    headers: Vec::new(),
                },
                None,
                Duration::from_millis(10),
            );
        }
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let (response, body) = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await
        .expect("round trip");
    assert_eq!(response.code, 200);
    assert_eq!(read_body(body), b"all fine here");
    let ctx = response_ctx();
    let err = match tf.frontend.query_result(
        &ctx,
        QueryResultRequest {
            query_id: query_id.load(Ordering::SeqCst),
            http_response: Some(HttpResponse::default()),
            stats: None,
        },
    ) {
        Ok(_) => panic!("second response"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("response already received"));
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ResponseSentTwice
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_response_sent_twice() {
    let query_id = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let reply_query_id = query_id.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
        reply_query_id.store(msg.query_id, Ordering::SeqCst);
        spawn_protobuf_response(
            frontend.clone(),
            USER,
            msg.query_id,
            vec![remoteexec::new_string_message("first")],
        );
        spawn_protobuf_response(
            frontend,
            USER,
            msg.query_id,
            vec![remoteexec::new_string_message("second")],
        );
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let ctx = request_ctx();
    let stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    let message = stream.next_message(&ctx).expect("first response");
    assert!(matches!(
        first_string(&message).as_str(),
        "first" | "second"
    ));
    let err = match tf
        .frontend
        .receive_first_stream_message(
            &response_ctx(),
            Some(with_query_id(
                remoteexec::new_string_message("late"),
                query_id.load(Ordering::SeqCst),
            )),
        )
        .await
    {
        Ok(_) => panic!("duplicate response"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("response already received"));
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ResponseWithUnexpectedUserID
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_response_with_unexpected_user_id() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = Arc::new(tokio::sync::Mutex::new(Some(tx)));
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
        let frontend = frontend.clone();
        let query_id = msg.query_id;
        let tx = tx.clone();
        tokio::spawn(async move {
            let ctx = context_with_user(&RequestContext::background(), "some-other-user");
            let message = with_query_id(remoteexec::new_string_message("first"), query_id);
            let err = match frontend
                .receive_first_stream_message(&ctx, Some(message))
                .await
            {
                Ok(_) => panic!("wrong user"),
                Err(err) => err,
            };
            assert!(err.to_string().contains("expected user"));
            assert!(err.to_string().contains("some-other-user"));
            if let Some(tx) = tx.lock().await.take() {
                let _ = tx.send(());
            }
        });
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let ctx = request_ctx();
    let _stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .expect("timed out waiting for the querier error")
        .expect("response task");
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_MultipleConcurrentResponses
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_multiple_concurrent_responses() {
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        let request = match &msg.payload {
            Some(mimir_proto::schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(
                request,
            )) => decode_any(request.payload.as_ref().expect("payload")).expect("decode"),
            _ => panic!("expected protobuf payload"),
        };
        let response = mimir_frontend::v2::frontend::query_result_evaluate_response(
            msg.query_id,
            mimir_proto::querierpb::EvaluateQueryResponse {
                message: Some(
                    mimir_proto::querierpb::evaluate_query_response::Message::StringValue(
                        mimir_proto::querierpb::EvaluateQueryResponseStringValue {
                            node_index: request.batch_size as i64,
                            value: format!("response-{}", request.batch_size),
                        },
                    ),
                ),
            },
        );
        spawn_protobuf_response(frontend, &msg.user_id, msg.query_id, vec![response]);
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let mut tasks = Vec::new();
    for idx in 0..50u64 {
        let frontend = tf.frontend.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..5 {
                let ctx = request_ctx();
                let stream = frontend
                    .do_protobuf_request(
                        &ctx,
                        EvaluateQueryRequest {
                            batch_size: idx,
                            ..Default::default()
                        },
                        SystemTime::now(),
                        SystemTime::now(),
                    )
                    .await
                    .expect("do protobuf");
                let message = match stream.next_message(&ctx) {
                    Ok(message) => message,
                    Err(err) => panic!("idx={idx} err={err}"),
                };
                assert_eq!(first_string(&message), format!("response-{idx}"));
                stream.close();
            }
        }));
    }
    for task in tasks {
        task.await.expect("concurrent request");
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_ShouldTrackPerRequestMetrics
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_frontend_should_track_per_request_metrics() {
    for protobuf in [false, true] {
        let registry = prometheus::Registry::new();
        let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
            if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
                if protobuf {
                    spawn_protobuf_response(
                        frontend,
                        USER,
                        msg.query_id,
                        vec![remoteexec::new_string_message("the message")],
                    );
                } else {
                    spawn_http_response(
                        frontend,
                        USER,
                        msg.query_id,
                        HttpResponse {
                            code: 200,
                            ..Default::default()
                        },
                        None,
                        Duration::ZERO,
                    );
                }
            }
            SchedulerToFrontend {
                status: SchedulerToFrontendStatus::OK as i32,
                ..Default::default()
            }
        });
        let tf = setup(false, reply, Some(&registry)).await;
        let address = tf.frontend.cfg().scheduler_address.clone();
        let families = registry.gather();
        let hist = families
            .iter()
            .find(|family| family.get_name() == "cortex_query_frontend_enqueue_duration_seconds")
            .expect("enqueue duration metric");
        let metric = hist
            .get_metric()
            .iter()
            .find(|metric| {
                metric.get_label().iter().any(|label| {
                    label.get_name() == "scheduler_address" && label.get_value() == address
                })
            })
            .expect("scheduler label");
        assert_eq!(metric.get_histogram().get_sample_count(), 0);

        if protobuf {
            let ctx = request_ctx();
            let stream = tf
                .frontend
                .do_protobuf_request(
                    &ctx,
                    EvaluateQueryRequest::default(),
                    SystemTime::now(),
                    SystemTime::now(),
                )
                .await
                .expect("do protobuf");
            let _ = stream.next_message(&ctx).expect("message");
        } else {
            let (_, body) = tf
                .frontend
                .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
                .await
                .expect("round trip");
            drop(body);
        }
        wait_for(|| {
            registry
                .gather()
                .iter()
                .find(|family| {
                    family.get_name() == "cortex_query_frontend_enqueue_duration_seconds"
                })
                .and_then(|family| {
                    family
                        .get_metric()
                        .iter()
                        .find(|metric| {
                            metric.get_label().iter().any(|label| {
                                label.get_name() == "scheduler_address"
                                    && label.get_value() == address
                            })
                        })
                        .map(|metric| metric.get_histogram().get_sample_count() == 1)
                })
                .unwrap_or(false)
        })
        .await;
        tf.frontend.scheduler_workers().instance_removed(&address);
        assert!(registry
            .gather()
            .iter()
            .find(|family| family.get_name() == "cortex_query_frontend_enqueue_duration_seconds")
            .is_none_or(|family| family.get_metric().is_empty()));
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestWithClosingGrpcServer
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_with_closing_grpc_server() {
    let connections = Arc::new(AtomicUsize::new(0));
    let reply: Arc<ReplyFn> = Arc::new(|_, msg| {
        let status = if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
            SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT
        } else {
            SchedulerToFrontendStatus::OK
        };
        SchedulerToFrontend {
            status: status as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    assert!(tf.states[0].connections.load(Ordering::SeqCst) >= 1);
    for _ in 0..2 {
        let (response, _) = tf
            .frontend
            .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
            .await
            .expect("429 response");
        assert_eq!(response.code, 429);
        let _ = connections;
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestQueryDecoding
#[test]
fn test_query_decoding() {
    let f = Frontend::new(
        Config {
            query_store_after: Duration::from_secs(12 * 3600),
            ..Config::default()
        },
        Arc::new(test_limits),
        None,
    )
    .expect("frontend");
    let ctx = context_with_user(&RequestContext::background(), "tenant-0");
    let now = SystemTime::now();
    for url in [
        "/prometheus/api/v1/label/__name__/values?start=1700000000",
        "/prometheus/api/v1/label/__name__/values?end=1700000000",
        "/prometheus/api/v1/label/__name__/values",
    ] {
        let dims = f
            .extract_touched_query_components_for_http_request(
                &ctx,
                &HttpRequest {
                    url: url.to_string(),
                    ..http_request()
                },
                now,
            )
            .expect("label query decodes");
        assert_eq!(dims.len(), 1);
    }
    let err = f
        .extract_touched_query_components_for_http_request(
            &ctx,
            &HttpRequest {
                method: ";".to_string(),
                ..http_request()
            },
            now,
        )
        .expect_err("malformed request");
    assert!(!err.to_string().is_empty());
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_MaxInflightDispatchedMetricsDisabledByDefault
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_max_inflight_dispatched_metrics_disabled_by_default() {
    let registry = prometheus::Registry::new();
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        spawn_http_response(
            frontend,
            USER,
            msg.query_id,
            HttpResponse::default(),
            None,
            Duration::ZERO,
        );
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, Some(&registry)).await;
    let (_, body) = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await
        .expect("round trip");
    drop(body);
    assert!(!registry.gather().iter().any(|family| {
        family.get_name() == mimir_frontend::inflight::COUNT_NAME
            || family.get_name() == mimir_frontend::inflight::AGE_NAME
    }));
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_MaxInflightDispatchedMetrics
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_max_inflight_dispatched_metrics() {
    let registry = prometheus::Registry::new();
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let started_reply = started.clone();
    let release_reply = release.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
        if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
            let started = started_reply.clone();
            let release = release_reply.clone();
            let query_id = msg.query_id;
            tokio::spawn(async move {
                started.add_permits(1);
                let _ = release.acquire().await;
                let _ = frontend.query_result(
                    &context_with_user(&RequestContext::background(), USER),
                    QueryResultRequest {
                        query_id,
                        http_response: Some(HttpResponse {
                            code: 200,
                            ..Default::default()
                        }),
                        stats: None,
                    },
                );
            });
        }
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup_with_schedulers(&[false], 5, reply, Some(&registry), |cfg| {
        cfg.max_inflight_metrics_enabled = true;
    })
    .await;
    let mut tasks = Vec::new();
    for _ in 0..3 {
        let frontend = tf.frontend.clone();
        tasks.push(tokio::spawn(async move {
            let (_, body) = frontend
                .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
                .await
                .expect("round trip");
            drop(body);
        }));
    }
    for _ in 0..3 {
        started.acquire().await.expect("started").forget();
    }
    let peak = max_inflight_value(&registry, false);
    assert_eq!(peak, 3.0);
    assert!(max_inflight_age_count(&registry) >= 1);
    release.add_permits(3);
    for task in tasks {
        task.await.expect("request");
    }
    assert_eq!(max_inflight_value(&registry, true), 3.0);
    assert_eq!(max_inflight_value(&registry, false), 0.0);
    assert_eq!(max_inflight_age_count(&registry), 0);
}

fn max_inflight_value(registry: &prometheus::Registry, _call_collect: bool) -> f64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == mimir_frontend::inflight::COUNT_NAME)
        .and_then(|family| family.get_metric().first())
        .map(|metric| metric.get_gauge().get_value())
        .unwrap_or(0.0)
}

fn max_inflight_age_count(registry: &prometheus::Registry) -> usize {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == mimir_frontend::inflight::AGE_NAME)
        .map(|family| family.get_metric().len())
        .unwrap_or(0)
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_MaxInflightDispatchedMetrics_ClosingResponseBodyMoreThanOnce
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_max_inflight_dispatched_metrics_closing_response_body_more_than_once() {
    let registry = prometheus::Registry::new();
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        spawn_http_response(
            frontend,
            USER,
            msg.query_id,
            HttpResponse::default(),
            None,
            Duration::ZERO,
        );
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup_with_schedulers(&[false], 5, reply, Some(&registry), |cfg| {
        cfg.max_inflight_metrics_enabled = true;
    })
    .await;
    let (_, body) = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await
        .expect("round trip");
    let mut body = body.expect("body");
    let mut contents = Vec::new();
    body.read_to_end(&mut contents).expect("read");
    drop(body);
    assert_eq!(max_inflight_value(&registry, false), 1.0);
    assert_eq!(max_inflight_value(&registry, true), 0.0);
    assert_eq!(max_inflight_age_count(&registry), 0);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_MaxInflightDispatchedMetrics_NoLeakWhenQueryFails
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_max_inflight_dispatched_metrics_no_leak_when_query_fails() {
    for status in [
        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT,
        SchedulerToFrontendStatus::ERROR,
        SchedulerToFrontendStatus::SHUTTING_DOWN,
    ] {
        let registry = prometheus::Registry::new();
        let tf = setup_with_schedulers(&[false], 5, status_reply(status), Some(&registry), |cfg| {
            cfg.max_inflight_metrics_enabled = true
        })
        .await;
        if let Ok((_, body)) = tf
            .frontend
            .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
            .await
        {
            drop(body);
        }
        assert_eq!(max_inflight_value(&registry, false), 1.0);
        assert_eq!(max_inflight_value(&registry, true), 0.0);
        assert_eq!(max_inflight_age_count(&registry), 0);
        let family = registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "cortex_query_frontend_queries_in_progress")
            .expect("in-progress");
        assert_eq!(family.get_metric()[0].get_gauge().get_value(), 0.0);
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_MaxInflightDispatchedMetrics_NoLeakWhenCallerCancels
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_max_inflight_dispatched_metrics_no_leak_when_caller_cancels() {
    let registry = prometheus::Registry::new();
    let enqueued = Arc::new(tokio::sync::Notify::new());
    let enqueued_reply = enqueued.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |_, _| {
        enqueued_reply.notify_one();
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup_with_schedulers(&[false], 5, reply, Some(&registry), |cfg| {
        cfg.max_inflight_metrics_enabled = true;
    })
    .await;
    let caller = response_ctx();
    let request = tokio::spawn({
        let frontend = tf.frontend.clone();
        let caller = caller.clone();
        async move {
            frontend
                .round_trip_grpc(&caller, http_request(), SystemTime::now())
                .await
        }
    });
    enqueued.notified().await;
    caller.cancel(FrontendError::Canceled("context canceled".into()));
    let _ = request.await.expect("request");
    assert_eq!(max_inflight_value(&registry, false), 1.0);
    assert_eq!(max_inflight_value(&registry, true), 0.0);
    assert_eq!(max_inflight_age_count(&registry), 0);
}

#[test]
fn restarted_frontends_allocate_independent_query_ids() {
    let ctx = response_ctx();
    let ids: std::collections::HashSet<_> = (0..4)
        .map(|_| {
            let frontend = Frontend::new(Config::default(), Arc::new(test_limits), None).unwrap();
            let first = frontend.create_new_request(&ctx).unwrap().0.query_id;
            assert_eq!(
                frontend.create_new_request(&ctx).unwrap().0.query_id,
                first.wrapping_add(1)
            );
            first
        })
        .collect();
    assert!(ids.len() > 1);
}

#[tokio::test]
async fn connected_schedulers_tracks_worker_map() {
    let registry = prometheus::Registry::new();
    let f = Frontend::new(Config::default(), Arc::new(test_limits), Some(&registry)).unwrap();
    let count = || {
        registry
            .gather()
            .into_iter()
            .find(|m| m.get_name() == "cortex_query_frontend_connected_schedulers")
            .unwrap()
            .get_metric()[0]
            .get_gauge()
            .get_value()
    };
    assert_eq!(count(), 0.0);
    f.scheduler_workers().instance_added("localhost:9195", true);
    assert_eq!(count(), 1.0);
    f.scheduler_workers().instance_removed("localhost:9195");
    assert_eq!(count(), 0.0);
}

#[tokio::test]
async fn scheduler_ring_client_uses_frontend_registry() {
    let registry = prometheus::Registry::new();
    let mut cfg = Config::default();
    cfg.query_scheduler_discovery.mode = "ring".into();
    cfg.query_scheduler_discovery
        .ring
        .get_or_insert_with(Default::default)
        .kvstore
        .store = "inmemory".into();
    let f = Frontend::new(cfg, Arc::new(test_limits), Some(&registry)).unwrap();
    f.start().unwrap();
    assert!(registry
        .gather()
        .iter()
        .any(|family| family.get_name() == "cortex_ring_tokens_total"
            && family.get_metric().iter().any(|m| m
                .get_label()
                .iter()
                .any(|l| l.get_name() == "name"
                    && l.get_value() == "query-frontend-query-scheduler-client"))));
    f.stop_and_await_terminated().await;
}

#[test]
fn callback_authority_brackets_ipv6_literals() {
    let cfg = Config {
        addr: "2001:db8::1".into(),
        port: 9095,
        ..Default::default()
    };
    assert_eq!(cfg.frontend_address(), "[2001:db8::1]:9095");
}

#[tokio::test]
async fn async_http_body_preserves_terminal_cause_after_metadata() {
    for aborted in [false, true] {
        let f = Frontend::new(Config::default(), Arc::new(test_limits), None).unwrap();
        let (req, cancel, _) = f.create_new_request(&response_ctx()).unwrap();
        let rx = req.http_response_receiver.clone();
        let task = tokio::spawn(async move {
            let first = metadata_message(req.query_id, 200, vec![]);
            if aborted {
                f.receive_result_for_http_request_async(&req, first, futures::stream::pending())
                    .await
            } else {
                f.receive_result_for_http_request_async(
                    &req,
                    first,
                    futures::stream::iter([
                        Ok(body_message(req.query_id, b"prefix".to_vec())),
                        Err(FrontendError::message("transport lost")),
                    ]),
                )
                .await
            }
        });
        let res = rx.lock().await.recv().await.unwrap();
        if aborted {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        } else {
            assert!(task.await.unwrap().is_err());
        }
        let read = tokio::task::spawn_blocking(move || {
            let mut bytes = Vec::new();
            let err = res
                .body_stream
                .unwrap()
                .lock()
                .read_to_end(&mut bytes)
                .unwrap_err();
            (bytes, err)
        });
        let result = tokio::time::timeout(Duration::from_secs(2), read).await;
        cancel.cancel(FrontendError::message("test finished"));
        let (bytes, err) = result
            .expect("body must terminate independently of cancellation")
            .unwrap();
        if aborted {
            assert!(err.to_string().contains("cancelled"));
        } else {
            assert_eq!(bytes, b"prefix");
            assert!(err.to_string().contains("transport lost"));
        }
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendCreateNewRequestRootQueryID
#[test]
fn test_frontend_create_new_request_root_query_id() {
    let f = Frontend::new(Config::default(), Arc::new(test_limits), None).expect("frontend");
    let root_query_id = "3f2b7c14-9d5a-4e61-8b0f-6a2c9d4e7f10";
    let ctx =
        context_with_user(&RequestContext::background(), "test").with_root_query_id(root_query_id);
    let (request, _, _) = f.create_new_request(&ctx).expect("request");
    assert_eq!(request.root_query_id, root_query_id);

    let ctx = context_with_user(&RequestContext::background(), "test");
    let (request, _, _) = f.create_new_request(&ctx).expect("request");
    assert!(request.root_query_id.is_empty());
    assert_ne!(request.query_id.to_string(), request.root_query_id);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendToSchedulerEnqueueRequestRootQueryID
#[test]
fn test_frontend_to_scheduler_enqueue_request_root_query_id() {
    let root_query_id = "3f2b7c14-9d5a-4e61-8b0f-6a2c9d4e7f10";
    for expected in [root_query_id, ""] {
        let mut request = mimir_frontend::v2::frontend::FrontendRequest::new(
            117,
            expected.to_string(),
            "test".to_string(),
            false,
            RequestContext::background(),
        );
        request.payload = FrontendRequestPayload::Http(Arc::new(HttpRequest {
            method: "GET".to_string(),
            url: "/hello".to_string(),
            ..Default::default()
        }));
        let message = FrontendToSchedulerAdapter
            .frontend_to_scheduler_enqueue_request(&request, "frontend-12345")
            .expect("enqueue message");
        assert_eq!(message.query_id, 117);
        assert_eq!(message.root_query_id, expected);
    }
}

async fn stream_http_response(
    frontend: Arc<Frontend>,
    query_id: u64,
    messages: Vec<mimir_proto::frontendv2pb::QueryResultStreamRequest>,
) -> Result<(), FrontendError> {
    let ctx = response_ctx();
    let mut messages: VecDeque<_> = messages
        .into_iter()
        .map(|message| with_query_id(message, query_id))
        .collect();
    let Some(first) = messages.pop_front() else {
        return Ok(());
    };
    let req = frontend
        .receive_first_stream_message(&ctx, Some(first.clone()))
        .await?;
    let mut rest = messages;
    if matches!(
        first.data,
        Some(mimir_proto::frontendv2pb::query_result_stream_request::Data::Metadata(_))
    ) {
        frontend
            .receive_result_for_http_request(&req, first, || Ok(rest.pop_front()))
            .await
    } else {
        frontend
            .receive_result_for_protobuf_request(&req, first, || Ok(rest.pop_front()))
            .await
    }
}

fn metadata_message(
    query_id: u64,
    code: i32,
    headers: Vec<mimir_proto::httpgrpcpb::Header>,
) -> mimir_proto::frontendv2pb::QueryResultStreamRequest {
    mimir_frontend::v2::frontend::query_result_metadata(query_id, code, headers, None)
}

fn body_message(
    query_id: u64,
    chunk: Vec<u8>,
) -> mimir_proto::frontendv2pb::QueryResultStreamRequest {
    mimir_frontend::v2::frontend::query_result_body(query_id, chunk)
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendStreamingResponse
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_frontend_streaming_response() {
    for (name, messages, expected_body) in [
        (
            "metadata and chunks",
            vec![
                metadata_message(
                    0,
                    200,
                    vec![mimir_proto::httpgrpcpb::Header {
                        key: "Content-Length".to_string(),
                        values: vec!["18".to_string()],
                    }],
                ),
                body_message(0, b"result stream ".to_vec()),
                body_message(0, b"body".to_vec()),
            ],
            &b"result stream body"[..],
        ),
        (
            "metadata only",
            vec![metadata_message(0, 200, Vec::new())],
            &b""[..],
        ),
        (
            "empty chunks",
            vec![
                metadata_message(0, 200, Vec::new()),
                body_message(0, Vec::new()),
                body_message(0, Vec::new()),
            ],
            &b""[..],
        ),
    ] {
        let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
            let messages = vec![
                metadata_message(
                    msg.query_id,
                    200,
                    vec![mimir_proto::httpgrpcpb::Header {
                        key: "Content-Length".to_string(),
                        values: vec!["18".to_string()],
                    }],
                ),
                body_message(msg.query_id, b"result stream ".to_vec()),
                body_message(msg.query_id, b"body".to_vec()),
            ];
            let _ = messages;
            let frontend = frontend.clone();
            let query_id = msg.query_id;
            tokio::spawn(async move {
                let _ = frontend;
                let _ = query_id;
            });
            SchedulerToFrontend {
                status: SchedulerToFrontendStatus::OK as i32,
                ..Default::default()
            }
        });
        let _ = reply;
        let tf = setup(false, ok_reply(), None).await;
        let ctx = response_ctx();
        let (request, _, _) = tf.frontend.create_new_request(&ctx).expect("request");
        let query_id = request.query_id;
        tf.frontend.requests_in_progress().put(request);
        let messages = messages
            .into_iter()
            .map(|message| with_query_id(message, query_id))
            .collect();
        let receiver = tf
            .frontend
            .requests_in_progress()
            .get(query_id)
            .expect("registered request")
            .http_response_receiver
            .clone();
        stream_http_response(tf.frontend.clone(), query_id, messages)
            .await
            .expect("stream response");
        let response = receiver
            .lock()
            .await
            .recv()
            .await
            .expect("streamed response");
        assert_eq!(
            response
                .query_result
                .http_response
                .expect("http response")
                .code,
            200,
            "{name}"
        );
        let body = response.body_stream.expect("body stream");
        let body = read_body(Some(Box::new(mimir_frontend::v2::frontend::SharedReader(
            body,
        ))));
        assert_eq!(body, expected_body, "{name}");
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendStreamingResponseAfterCancellationDoesNotLeak
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_frontend_streaming_response_after_cancellation_does_not_leak() {
    let tf = setup(false, ok_reply(), None).await;
    let ctx = response_ctx();
    let (request, request_ctx, _) = tf.frontend.create_new_request(&ctx).expect("request");
    let query_id = request.query_id;
    tf.frontend.requests_in_progress().put(request);
    request_ctx.cancel(FrontendError::message("request cancelled"));

    let result = stream_http_response(
        tf.frontend.clone(),
        query_id,
        vec![
            metadata_message(query_id, 200, Vec::new()),
            body_message(query_id, b"a body chunk nobody will read".to_vec()),
        ],
    )
    .await;
    assert!(result.is_err());
    tf.frontend.requests_in_progress().delete(query_id);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendStreamingResponseDiscardedAfterDrainDoesNotLeak
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_frontend_streaming_response_discarded_after_drain_does_not_leak() {
    let tf = setup(false, ok_reply(), None).await;
    let ctx = response_ctx();
    let (request, request_ctx, _) = tf.frontend.create_new_request(&ctx).expect("request");
    let query_id = request.query_id;
    let receiver = request.http_response_receiver.clone();
    tf.frontend.requests_in_progress().put(request);

    let streaming = tokio::spawn({
        let frontend = tf.frontend.clone();
        async move {
            stream_http_response(
                frontend,
                query_id,
                vec![
                    metadata_message(query_id, 200, Vec::new()),
                    body_message(query_id, b"discarded body".to_vec()),
                ],
            )
            .await
        }
    });
    let response = tokio::time::timeout(Duration::from_secs(1), receiver.lock().await.recv())
        .await
        .expect("metadata arrives");
    assert!(response.is_some());
    request_ctx.cancel(FrontendError::message("request cancelled"));
    let _ = tokio::time::timeout(Duration::from_secs(1), streaming)
        .await
        .expect("stream task finishes");
    tf.frontend.requests_in_progress().delete(query_id);
}
