use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_frontend::querymiddleware::limits::ParallelismLimiter;
use mimir_frontend::v2::frontend::{
    context_with_parallelism_limiter, context_with_user, Config, Frontend, FrontendError,
    FrontendRequest, RequestContext,
};
use mimir_frontend::v2::queue_reservation::{
    cancel_request_for_reservation, context_with_reservation_member,
    context_with_reservation_scope, outcome_for_error, reservation_rejected, QueueReservation,
    QueueReservationScope, ReserveResult, ScopeReservation,
};
include!("remoteexec_messages.rs");

use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::querierpb::EvaluateQueryRequest;
use mimir_proto::schedulerpb::scheduler_for_frontend_server::{
    SchedulerForFrontend, SchedulerForFrontendServer,
};
use mimir_proto::schedulerpb::{
    FrontendToScheduler, FrontendToSchedulerType, SchedulerToFrontend, SchedulerToFrontendStatus,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};

const USER: &str = "test";
type ReplyFn = dyn Fn(&FrontendToScheduler) -> SchedulerToFrontend + Send + Sync;

struct Scheduler {
    messages: Mutex<Vec<FrontendToScheduler>>,
    reply: Arc<ReplyFn>,
    supported: Arc<AtomicBool>,
    close_on_reserve: Arc<AtomicBool>,
    close_on_enqueue: Arc<AtomicBool>,
}

struct Svc {
    state: Arc<Scheduler>,
}

#[tonic::async_trait]
impl SchedulerForFrontend for Svc {
    type FrontendLoopStream = ReceiverStream<Result<SchedulerToFrontend, tonic::Status>>;

    async fn frontend_loop(
        &self,
        request: tonic::Request<tonic::Streaming<FrontendToScheduler>>,
    ) -> Result<tonic::Response<Self::FrontendLoopStream>, tonic::Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(64);
        let state = self.state.clone();
        tokio::spawn(async move {
            while let Ok(Some(msg)) = inbound.message().await {
                state.messages.lock().push(msg.clone());
                if (msg.r#type == FrontendToSchedulerType::RESERVE as i32
                    && state.close_on_reserve.load(Ordering::Acquire))
                    || (msg.r#type == FrontendToSchedulerType::ENQUEUE as i32
                        && state.close_on_enqueue.load(Ordering::Acquire))
                {
                    break;
                }
                let mut reply = (state.reply)(&msg);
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

struct Fixture {
    frontend: Arc<Frontend>,
    schedulers: Vec<Arc<Scheduler>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.frontend.scheduler_workers().stop_all();
        for task in &self.tasks {
            task.abort();
        }
    }
}

fn ok() -> SchedulerToFrontend {
    SchedulerToFrontend {
        status: SchedulerToFrontendStatus::OK as i32,
        ..Default::default()
    }
}

fn status(status: SchedulerToFrontendStatus) -> SchedulerToFrontend {
    SchedulerToFrontend {
        status: status as i32,
        ..Default::default()
    }
}

fn ok_reply() -> Arc<ReplyFn> {
    Arc::new(|_| ok())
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

fn limits(_: &str) -> Duration {
    Duration::from_secs(13 * 3600)
}

fn messages(scheduler: &Scheduler, typ: FrontendToSchedulerType) -> Vec<FrontendToScheduler> {
    scheduler
        .messages
        .lock()
        .iter()
        .filter(|msg| msg.r#type == typ as i32)
        .cloned()
        .collect()
}

fn total(schedulers: &[Arc<Scheduler>], typ: FrontendToSchedulerType) -> usize {
    schedulers
        .iter()
        .map(|scheduler| messages(scheduler, typ).len())
        .sum()
}

async fn setup_schedulers(
    supported: &[bool],
    concurrency: usize,
    reply: Arc<ReplyFn>,
    registry: Option<&prometheus::Registry>,
) -> Fixture {
    let flags: Vec<_> = supported
        .iter()
        .map(|supported| Arc::new(AtomicBool::new(*supported)))
        .collect();
    setup_with_supported_flags(flags, concurrency, reply, registry).await
}

async fn setup_with_supported_flags(
    supported: Vec<Arc<AtomicBool>>,
    concurrency: usize,
    reply: Arc<ReplyFn>,
    registry: Option<&prometheus::Registry>,
) -> Fixture {
    setup_with_queue_reservation(supported, concurrency, true, reply, registry).await
}

async fn setup_with_queue_reservation(
    supported: Vec<Arc<AtomicBool>>,
    concurrency: usize,
    queue_reservation_enabled: bool,
    reply: Arc<ReplyFn>,
    registry: Option<&prometheus::Registry>,
) -> Fixture {
    let mut schedulers = Vec::new();
    let mut tasks = Vec::new();
    let mut addresses = Vec::new();
    for supported in supported {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind scheduler");
        let addr = listener.local_addr().expect("address");
        let state = Arc::new(Scheduler {
            messages: Mutex::new(Vec::new()),
            reply: reply.clone(),
            supported,
            close_on_reserve: Arc::new(AtomicBool::new(false)),
            close_on_enqueue: Arc::new(AtomicBool::new(false)),
        });
        let svc = Svc {
            state: state.clone(),
        };
        tasks.push(tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(SchedulerForFrontendServer::new(svc))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        }));
        addresses.push(addr.to_string());
        schedulers.push(state);
    }
    let cfg = Config {
        scheduler_address: addresses[0].clone(),
        worker_concurrency: concurrency,
        queue_reservation_enabled,
        look_back_delta: Duration::from_secs(300),
        ..Config::default()
    };
    let frontend = Frontend::new(cfg, Arc::new(limits), registry).expect("frontend");
    frontend.start_and_await_running().await.expect("start");
    for address in addresses.iter().skip(1) {
        frontend.scheduler_workers().add_scheduler(address);
    }
    for state in &schedulers {
        let state = state.clone();
        wait_for(move || {
            state
                .messages
                .lock()
                .iter()
                .any(|msg| msg.r#type == FrontendToSchedulerType::INIT as i32)
        })
        .await;
    }
    let supported = schedulers
        .iter()
        .filter(|scheduler| scheduler.supported.load(Ordering::Acquire))
        .count();
    wait_for({
        let frontend = frontend.clone();
        move || {
            frontend.scheduler_workers().reservation_streams().count() == supported * concurrency
        }
    })
    .await;
    Fixture {
        frontend,
        schedulers,
        tasks,
    }
}

async fn setup_one(
    supported: bool,
    reply: Arc<ReplyFn>,
    registry: Option<&prometheus::Registry>,
) -> Fixture {
    setup_schedulers(&[supported], 5, reply, registry).await
}

fn test_worker() -> mimir_frontend::v2::frontend_scheduler_worker::FrontendSchedulerWorker {
    mimir_frontend::v2::frontend_scheduler_worker::FrontendSchedulerWorker::new(
        "scheduler".to_string(),
        "frontend".to_string(),
        mimir_frontend::v2::frontend::SharedQueue::new().receiver(),
        mimir_frontend::v2::frontend::SharedQueue::new().receiver(),
        Arc::new(mimir_frontend::v2::frontend_scheduler_worker::ReservationStreamCount::new()),
        Default::default(),
        1,
        prometheus::Histogram::with_opts(prometheus::HistogramOpts::new("test", "test"))
            .expect("histogram"),
        Arc::new(mimir_frontend::v2::frontend_scheduler_worker::NopLogger),
        mimir_frontend::v2::frontend::GrpcClientConfig::default(),
    )
}

fn granted_test_reservation(
    frontend: &Arc<Frontend>,
) -> (
    Arc<QueueReservation>,
    mimir_frontend::v2::frontend_scheduler_worker::FrontendSchedulerWorker,
) {
    let reservation = Arc::new(QueueReservation::new(
        frontend.clone(),
        USER.to_string(),
        "root-query".to_string(),
        1,
        mimir_frontend::v2::frontend::SharedQueue::new().receiver(),
    ));
    let worker = test_worker();
    reservation.set_worker_for_test(worker.clone());
    reservation.set_reservation_id_for_test("reservation");
    reservation.finish_done_for_test();
    (reservation, worker)
}

fn request_ctx() -> RequestContext {
    context_with_parallelism_limiter(
        &context_with_user(&RequestContext::background(), USER),
        Arc::new(ParallelismLimiter::new(usize::MAX)),
    )
}

fn scoped_ctx(max_parallelism: usize) -> (RequestContext, QueueReservationScope) {
    let scope = QueueReservationScope::new();
    let ctx = context_with_parallelism_limiter(
        &context_with_reservation_scope(&request_ctx(), scope.clone()),
        Arc::new(ParallelismLimiter::new(max_parallelism)),
    );
    (ctx, scope)
}

fn send_protobuf_response(
    frontend: Arc<Frontend>,
    user: String,
    query_id: u64,
    messages: Vec<QueryResultStreamRequest>,
) {
    tokio::spawn(async move {
        let ctx = context_with_user(&RequestContext::background(), &user);
        let mut messages: std::collections::VecDeque<_> = messages
            .into_iter()
            .map(|mut message| {
                message.query_id = query_id;
                message
            })
            .collect();
        let Some(first) = messages.pop_front() else {
            return;
        };
        let Ok(request) = frontend
            .receive_first_stream_message(&ctx, Some(first.clone()))
            .await
        else {
            return;
        };
        let mut rest = messages;
        let _ = frontend
            .receive_result_for_protobuf_request(&request, first, || Ok(rest.pop_front()))
            .await;
    });
}

async fn do_group_requests(
    frontend: Arc<Frontend>,
    ctx: RequestContext,
    scope: QueueReservationScope,
    count: usize,
) -> Vec<Arc<mimir_frontend::v2::frontend::ProtobufResponseStream>> {
    let members: Vec<_> = (0..count)
        .map(|_| scope.register().expect("register"))
        .collect();
    let mut streams = Vec::new();
    for member in members {
        let ctx = context_with_reservation_member(&ctx, member);
        streams.push(
            frontend
                .do_protobuf_request(
                    &ctx,
                    EvaluateQueryRequest::default(),
                    SystemTime::now(),
                    SystemTime::now(),
                )
                .await
                .expect("do protobuf"),
        );
    }
    streams
}

async fn complete_streams(
    frontend: Arc<Frontend>,
    scheduler: &Scheduler,
    streams: &[Arc<mimir_frontend::v2::frontend::ProtobufResponseStream>],
    ctx: &RequestContext,
) {
    for message in messages(scheduler, FrontendToSchedulerType::ENQUEUE) {
        send_protobuf_response(
            frontend.clone(),
            message.user_id,
            message.query_id,
            vec![remoteexec::new_string_message("result")],
        );
    }
    for stream in streams {
        let _ = stream.next_async(ctx).await.expect("stream result");
    }
}

fn reserve_messages(scheduler: &Scheduler) -> Vec<FrontendToScheduler> {
    messages(scheduler, FrontendToSchedulerType::RESERVE)
}

fn completes(scheduler: &Scheduler) -> Vec<String> {
    messages(scheduler, FrontendToSchedulerType::COMPLETE_RESERVATION)
        .into_iter()
        .map(|message| message.reservation_id)
        .collect()
}

fn aborts(scheduler: &Scheduler) -> Vec<String> {
    messages(scheduler, FrontendToSchedulerType::CANCEL)
        .into_iter()
        .filter(|message| message.query_id == 0)
        .map(|message| message.reservation_id)
        .collect()
}

fn enqueue_outcome(frontend: &Frontend, outcome: &str) -> f64 {
    frontend
        .enqueue_requests()
        .with_label_values(&[outcome])
        .get()
}

fn reservation_outcome(frontend: &Frontend, outcome: &str) -> f64 {
    frontend
        .queue_reservations()
        .with_label_values(&[outcome])
        .get()
}

impl Fixture {
    fn scheduler_workers_reservation_streams_count(&self) -> usize {
        self.frontend
            .scheduler_workers()
            .reservation_streams()
            .count()
    }
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_SchedulerUpgradedWhileFrontendRuns
