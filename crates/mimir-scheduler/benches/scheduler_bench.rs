#![allow(clippy::unwrap_used)]

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::queue::consumer_connections::ConsumerContext;
use mimir_common::services::{start_and_await_running, stop_and_await_terminated, ServiceContext};
use mimir_proto::httpgrpcpb::{Header, HttpRequest};
use mimir_proto::schedulerpb::scheduler_for_frontend_client::SchedulerForFrontendClient;
use mimir_proto::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient;
use mimir_proto::schedulerpb::{
    self, FrontendToScheduler, FrontendToSchedulerType, QuerierToScheduler, SchedulerToFrontend,
    SchedulerToFrontendStatus, SchedulerToQuerier,
};
use mimir_scheduler::scheduler::{FrontendLoopIo, QuerierLoopIo};
use mimir_scheduler::scheduler_request::{RequestContext, SchedulerRequest};
use mimir_scheduler::{frontend_server, querier_server, Config, Limits, Scheduler};
use prometheus::Registry;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tonic::Status;

const FRONTENDS: usize = 16;
const QUERIERS: usize = 16;
const REQS_PER_FRONTEND: usize = 256;
const RESERVATION_SLOTS: usize = 4;

struct NopLogger;

impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

struct BenchLimits;

impl Limits for BenchLimits {
    fn max_queriers_per_user(&self, _user: &str) -> i64 {
        0
    }
}

fn http_request() -> HttpRequest {
    HttpRequest {
        method: "GET".to_string(),
        url: "/prometheus/api/v1/query_range?query=sum(rate(http_requests_total%5B5m%5D))&start=1700000000&end=1700003600&step=15".to_string(),
        headers: vec![
            Header { key: "Accept".into(), values: vec!["application/json".into()] },
            Header { key: "X-Scope-OrgID".into(), values: vec!["tenant-0".into()] },
            Header { key: "User-Agent".into(), values: vec!["mimir-bench/1.0".into()] },
        ],
        body: bytes::Bytes::new(),
    }
}

fn new_scheduler(reservations: bool) -> Arc<Scheduler> {
    let cfg = Config {
        max_outstanding_per_tenant: 4096,
        queue_reservation_enabled: reservations,
        ..Config::default()
    };
    Scheduler::new(
        cfg,
        Arc::new(BenchLimits),
        Arc::new(NopLogger),
        Some(&Registry::new()),
    )
    .unwrap()
}

fn enqueue_message(query_id: u64, tenant: &str, reservation_id: &str) -> FrontendToScheduler {
    FrontendToScheduler {
        r#type: FrontendToSchedulerType::ENQUEUE as i32,
        query_id,
        user_id: tenant.to_string(),
        reservation_id: reservation_id.to_string(),
        additional_queue_dimensions: vec!["ingester".to_string()],
        payload: Some(schedulerpb::frontend_to_scheduler::Payload::HttpRequest(
            http_request(),
        )),
        ..Default::default()
    }
}

fn control_message(
    kind: FrontendToSchedulerType,
    tenant: &str,
    reservation_id: &str,
    slots: u64,
) -> FrontendToScheduler {
    FrontendToScheduler {
        r#type: kind as i32,
        user_id: tenant.to_string(),
        reservation_id: reservation_id.to_string(),
        slots,
        ..Default::default()
    }
}

struct MemFrontendIo {
    rx: mpsc::Receiver<FrontendToScheduler>,
    tx: mpsc::Sender<SchedulerToFrontend>,
}

#[async_trait]
impl FrontendLoopIo for MemFrontendIo {
    async fn recv(&mut self) -> Result<Option<FrontendToScheduler>, Status> {
        Ok(self.rx.recv().await)
    }

    async fn send(&mut self, message: SchedulerToFrontend) -> Result<(), Status> {
        self.tx
            .send(message)
            .await
            .map_err(|_| Status::unavailable("closed"))
    }
}

struct MemQuerierIo {
    rx: mpsc::Receiver<QuerierToScheduler>,
    tx: mpsc::Sender<SchedulerToQuerier>,
}

#[async_trait]
impl QuerierLoopIo for MemQuerierIo {
    async fn recv(&mut self) -> Result<Option<QuerierToScheduler>, Status> {
        Ok(self.rx.recv().await)
    }

    async fn send(&mut self, message: SchedulerToQuerier) -> Result<(), Status> {
        self.tx
            .send(message)
            .await
            .map_err(|_| Status::unavailable("closed"))
    }

    async fn send_error(&mut self, _error: Status) -> Result<(), Status> {
        Ok(())
    }
}

struct Completion {
    completed: AtomicU64,
    total: u64,
    done: tokio::sync::Notify,
}

impl Completion {
    fn new(total: u64) -> Arc<Self> {
        Arc::new(Self {
            completed: AtomicU64::new(0),
            total,
            done: tokio::sync::Notify::new(),
        })
    }

    fn record(&self) {
        if self.completed.fetch_add(1, Ordering::AcqRel) + 1 == self.total {
            self.done.notify_one();
        }
    }

    async fn wait(&self) {
        while self.completed.load(Ordering::Acquire) < self.total {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.completed.load(Ordering::Acquire) >= self.total {
                return;
            }
            notified.await;
        }
    }
}

async fn inproc_iteration(reservations: bool) -> Duration {
    let sched = new_scheduler(reservations);
    start_and_await_running(ServiceContext::background(), sched.as_ref())
        .await
        .unwrap();
    let completion = Completion::new((FRONTENDS * REQS_PER_FRONTEND) as u64);

    let mut querier_tasks = Vec::new();
    for qi in 0..QUERIERS {
        let (in_tx, in_rx) = mpsc::channel(64);
        let (out_tx, mut out_rx) = mpsc::channel(64);
        let s = sched.clone();
        querier_tasks.push(tokio::spawn(async move {
            let mut io = MemQuerierIo {
                rx: in_rx,
                tx: out_tx,
            };
            let _ = s
                .querier_loop_with_io(&mut io, ConsumerContext::background())
                .await;
        }));
        in_tx
            .send(QuerierToScheduler {
                querier_id: format!("querier-{qi}"),
            })
            .await
            .unwrap();
        let completion = completion.clone();
        querier_tasks.push(tokio::spawn(async move {
            while out_rx.recv().await.is_some() {
                if in_tx.send(QuerierToScheduler::default()).await.is_err() {
                    break;
                }
                completion.record();
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(20)).await;

    let start = Instant::now();
    let mut frontend_tasks = Vec::new();
    for fi in 0..FRONTENDS {
        let (in_tx, in_rx) = mpsc::channel(64);
        let (out_tx, mut out_rx) = mpsc::channel(64);
        let s = sched.clone();
        let loop_task = tokio::spawn(async move {
            let mut io = MemFrontendIo {
                rx: in_rx,
                tx: out_tx,
            };
            let _ = s.frontend_loop_with_io(&mut io).await;
        });
        frontend_tasks.push(tokio::spawn(async move {
            in_tx
                .send(FrontendToScheduler {
                    r#type: FrontendToSchedulerType::INIT as i32,
                    frontend_address: format!("10.0.0.{}:9095", fi + 1),
                    ..Default::default()
                })
                .await
                .unwrap();
            out_rx.recv().await.unwrap();
            let ok = SchedulerToFrontendStatus::OK as i32;
            let mut query_id = 1u64;
            if reservations {
                for ri in 0..REQS_PER_FRONTEND / RESERVATION_SLOTS {
                    let tenant = format!("tenant-{}", (fi + ri) % 8);
                    let reservation_id = format!("res-{fi}-{ri}");
                    in_tx
                        .send(control_message(
                            FrontendToSchedulerType::RESERVE,
                            &tenant,
                            &reservation_id,
                            RESERVATION_SLOTS as u64,
                        ))
                        .await
                        .unwrap();
                    assert_eq!(out_rx.recv().await.unwrap().status, ok);
                    for _ in 0..RESERVATION_SLOTS {
                        in_tx
                            .send(enqueue_message(query_id, &tenant, &reservation_id))
                            .await
                            .unwrap();
                        assert_eq!(out_rx.recv().await.unwrap().status, ok);
                        query_id += 1;
                    }
                    in_tx
                        .send(control_message(
                            FrontendToSchedulerType::COMPLETE_RESERVATION,
                            &tenant,
                            &reservation_id,
                            0,
                        ))
                        .await
                        .unwrap();
                    assert_eq!(out_rx.recv().await.unwrap().status, ok);
                }
            } else {
                for i in 0..REQS_PER_FRONTEND {
                    let tenant = format!("tenant-{}", (fi + i) % 8);
                    in_tx
                        .send(enqueue_message(query_id, &tenant, ""))
                        .await
                        .unwrap();
                    assert_eq!(out_rx.recv().await.unwrap().status, ok);
                    query_id += 1;
                }
            }
            (in_tx, loop_task)
        }));
    }
    let mut keep = Vec::new();
    for task in frontend_tasks {
        keep.push(task.await.unwrap());
    }
    completion.wait().await;
    let elapsed = start.elapsed();

    drop(keep);
    for task in querier_tasks {
        task.abort();
    }
    let _ = stop_and_await_terminated(ServiceContext::background(), sched.as_ref()).await;
    elapsed
}

async fn grpc_iteration() -> Duration {
    let sched = new_scheduler(false);
    start_and_await_running(ServiceContext::background(), sched.as_ref())
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(frontend_server(sched.clone()))
            .add_service(querier_server(sched.clone()))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let completion = Completion::new((FRONTENDS * REQS_PER_FRONTEND) as u64);

    let mut querier_tasks = Vec::new();
    for qi in 0..QUERIERS {
        let channel = channel.clone();
        let completion = completion.clone();
        querier_tasks.push(tokio::spawn(async move {
            let mut client = SchedulerForQuerierClient::new(channel);
            let (tx, rx) = mpsc::channel(64);
            tx.send(QuerierToScheduler {
                querier_id: format!("querier-{qi}"),
            })
            .await
            .unwrap();
            let mut stream = client
                .querier_loop(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .unwrap()
                .into_inner();
            while let Ok(Some(_)) = stream.message().await {
                if tx.send(QuerierToScheduler::default()).await.is_err() {
                    break;
                }
                completion.record();
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    let start = Instant::now();
    let mut frontend_tasks = Vec::new();
    for fi in 0..FRONTENDS {
        let channel = channel.clone();
        frontend_tasks.push(tokio::spawn(async move {
            let mut client = SchedulerForFrontendClient::new(channel);
            let (tx, rx) = mpsc::channel(64);
            tx.send(FrontendToScheduler {
                r#type: FrontendToSchedulerType::INIT as i32,
                frontend_address: format!("10.0.0.{}:9095", fi + 1),
                ..Default::default()
            })
            .await
            .unwrap();
            let mut stream = client
                .frontend_loop(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .unwrap()
                .into_inner();
            stream.message().await.unwrap().unwrap();
            for i in 0..REQS_PER_FRONTEND {
                let tenant = format!("tenant-{}", (fi + i) % 8);
                tx.send(enqueue_message((i + 1) as u64, &tenant, ""))
                    .await
                    .unwrap();
                let response = stream.message().await.unwrap().unwrap();
                assert_eq!(response.status, SchedulerToFrontendStatus::OK as i32);
            }
            (tx, stream)
        }));
    }
    let mut keep = Vec::new();
    for task in frontend_tasks {
        keep.push(task.await.unwrap());
    }
    completion.wait().await;
    let elapsed = start.elapsed();

    drop(keep);
    for task in querier_tasks {
        task.abort();
    }
    server.abort();
    let _ = stop_and_await_terminated(ServiceContext::background(), sched.as_ref()).await;
    elapsed
}

fn pending_request(query_id: u64) -> SchedulerRequest {
    SchedulerRequest {
        frontend_addr: "10.0.0.1:9095".into(),
        user_id: "tenant-0".into(),
        query_id,
        root_query_id: String::new(),
        http_request: None,
        protobuf_request: None,
        stats_enabled: false,
        additional_queue_dimensions: vec!["ingester".into()],
        enqueue_time: SystemTime::now(),
        dispatched: Arc::new(AtomicBool::new(false)),
        ctx: RequestContext::new(),
        queue_span: Arc::new(parking_lot::Mutex::new(None)),
        parent_span_context: Default::default(),
        reservation: Arc::new(parking_lot::Mutex::new(None)),
    }
}

fn end_to_end(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let total = (FRONTENDS * REQS_PER_FRONTEND) as u64;
    let mut group = c.benchmark_group("scheduler");
    group
        .sample_size(10)
        .throughput(Throughput::Elements(total));
    group.bench_function("inproc_16fe_16q_enqueue", |b| {
        b.iter_custom(|iters| {
            rt.block_on(async {
                let mut sum = Duration::ZERO;
                for _ in 0..iters {
                    sum += inproc_iteration(false).await;
                }
                sum
            })
        })
    });
    group.bench_function("inproc_16fe_16q_reservations", |b| {
        b.iter_custom(|iters| {
            rt.block_on(async {
                let mut sum = Duration::ZERO;
                for _ in 0..iters {
                    sum += inproc_iteration(true).await;
                }
                sum
            })
        })
    });
    group.bench_function("grpc_16fe_16q_loopback", |b| {
        b.iter_custom(|iters| {
            rt.block_on(async {
                let mut sum = Duration::ZERO;
                for _ in 0..iters {
                    sum += grpc_iteration().await;
                }
                sum
            })
        })
    });
    group.finish();
}

fn micro(c: &mut Criterion) {
    let mut group = c.benchmark_group("scheduler_micro");

    let parent = RequestContext::new();
    group.bench_function("request_context_child", |b| {
        b.iter(|| {
            let child = parent.child();
            child.cancel("request complete");
            black_box(child);
        })
    });

    let sched = new_scheduler(false);
    let qcu = sched.queue().query_component_utilization();
    let mut request = pending_request(0);
    group.bench_function("query_component_utilization", |b| {
        let mut query_id = 0u64;
        b.iter(|| {
            query_id += 1;
            request.query_id = query_id;
            qcu.mark_request_sent(Some(&request));
            qcu.mark_request_completed(Some(&request));
        })
    });

    let sched = new_scheduler(false);
    for i in 0..1_000u64 {
        sched.add_request_to_pending(pending_request(i));
    }
    group.bench_function("observe_queue_max_wait_1k", |b| {
        b.iter(|| sched.observe_queue_max_wait())
    });
    group.finish();
}

criterion_group!(benches, micro, end_to_end);
criterion_main!(benches);
