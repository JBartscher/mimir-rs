#![allow(clippy::unwrap_used)]
#![allow(non_snake_case, dead_code, unused_imports)]

//! Upstream queue and query-component utilization tests.

use std::sync::Arc;
use std::time::Duration;

use mimir_common::queue::ReservationKey;
use mimir_common::services::{start_and_await_running, stop_and_await_terminated, ServiceContext};
use mimir_proto::httpgrpcpb::HttpRequest;
use mimir_scheduler::query_component_utilization::{
    query_component_flags, QueryComponent, QueryComponentUtilization,
    INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION, INGESTER_QUEUE_DIMENSION,
    STORE_GATEWAY_QUEUE_DIMENSION,
};
use mimir_scheduler::scheduler_queue::{new_scheduler_queue, Limits, SchedulerQueue};
use mimir_scheduler::scheduler_request::SchedulerRequest;
use mimir_scheduler::summary::{SummaryOpts, SummaryVec};
use prometheus::{CounterVec, GaugeVec, Histogram, Opts};

fn test_qcu() -> (QueryComponentUtilization, Arc<SummaryVec>) {
    let metric = Arc::new(
        SummaryVec::new(
            SummaryOpts::new(
                "cortex_query_scheduler_querier_inflight_requests_test",
                "test",
            ),
            &["query_component"],
        )
        .unwrap(),
    );
    (
        QueryComponentUtilization::new(metric.clone()).unwrap(),
        metric,
    )
}

fn request(query_id: u64, component: &str) -> SchedulerRequest {
    SchedulerRequest {
        frontend_addr: "frontend".to_string(),
        user_id: "tenant-a".to_string(),
        query_id,
        root_query_id: String::new(),
        http_request: Some(HttpRequest {
            method: "GET".to_string(),
            url: "/x".to_string(),
            ..Default::default()
        }),
        protobuf_request: None,
        stats_enabled: false,
        additional_queue_dimensions: if component.is_empty() {
            Vec::new()
        } else {
            vec![component.to_string()]
        },
        enqueue_time: std::time::SystemTime::now(),
        dispatched: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ctx: mimir_scheduler::scheduler_request::RequestContext::new(),
        queue_span: Arc::new(parking_lot::Mutex::new(None)),
        parent_span_context: Default::default(),
        reservation: Arc::new(parking_lot::Mutex::new(None)),
    }
}

// Upstream: pkg/scheduler/query_component_utilization_test.go::TestQueryComponentUtilization_MarkRequestSent_ComponentRouting
#[test]
fn TestQueryComponentUtilization_MarkRequestSent_ComponentRouting() {
    let cases = [
        (INGESTER_QUEUE_DIMENSION, 1, 0),
        (STORE_GATEWAY_QUEUE_DIMENSION, 0, 1),
        (INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION, 1, 1),
        ("", 1, 1),
    ];
    for (component, ingester, store_gateway) in cases {
        let (qcu, _) = test_qcu();
        qcu.mark_request_sent(Some(&request(1, component)));
        assert_eq!(
            ingester,
            qcu.get_for_component(QueryComponent::from("ingester"))
        );
        assert_eq!(
            store_gateway,
            qcu.get_for_component(QueryComponent::from("store-gateway"))
        );
    }
}

// Upstream: pkg/scheduler/query_component_utilization_test.go::TestQueryComponentUtilization_MarkRequestCompleted_Balanced
#[test]
fn TestQueryComponentUtilization_MarkRequestCompleted_Balanced() {
    let (qcu, _) = test_qcu();
    let req = request(1, INGESTER_QUEUE_DIMENSION);
    qcu.mark_request_sent(Some(&req));
    assert_eq!(1, qcu.get_for_component(QueryComponent::from("ingester")));
    qcu.mark_request_completed(Some(&req));
    assert_eq!(0, qcu.get_for_component(QueryComponent::from("ingester")));
}

// Upstream: pkg/scheduler/query_component_utilization_test.go::TestQueryComponentUtilization_MarkRequestCompleted_UnknownKeyDoesNotDecrement
#[test]
fn TestQueryComponentUtilization_MarkRequestCompleted_UnknownKeyDoesNotDecrement() {
    let (qcu, _) = test_qcu();
    qcu.mark_request_sent(Some(&request(1, INGESTER_QUEUE_DIMENSION)));
    qcu.mark_request_completed(Some(&request(99, INGESTER_QUEUE_DIMENSION)));
    assert_eq!(1, qcu.get_for_component(QueryComponent::from("ingester")));
}

// Upstream: pkg/scheduler/query_component_utilization_test.go::TestQueryComponentUtilization_NilRequestIsNoop
#[test]
fn TestQueryComponentUtilization_NilRequestIsNoop() {
    let (qcu, _) = test_qcu();
    qcu.mark_request_sent(None);
    assert_eq!(0, qcu.get_for_component(QueryComponent::from("ingester")));
    assert_eq!(
        0,
        qcu.get_for_component(QueryComponent::from("store-gateway"))
    );
    qcu.mark_request_sent(Some(&request(1, INGESTER_QUEUE_DIMENSION)));
    qcu.mark_request_completed(None);
    assert_eq!(1, qcu.get_for_component(QueryComponent::from("ingester")));
}

// Upstream: pkg/scheduler/query_component_utilization_test.go::TestQueryComponentUtilization_GetForComponent_UnknownComponentReturnsZero
#[test]
fn TestQueryComponentUtilization_GetForComponent_UnknownComponentReturnsZero() {
    let (qcu, _) = test_qcu();
    qcu.mark_request_sent(Some(&request(
        1,
        INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION,
    )));
    assert_eq!(
        0,
        qcu.get_for_component(QueryComponent::from("not-a-real-component"))
    );
}

// Upstream: pkg/scheduler/query_component_utilization_test.go::TestQueryComponentUtilization_BalancedUnderConcurrency
#[test]
fn TestQueryComponentUtilization_BalancedUnderConcurrency() {
    let (qcu, _) = test_qcu();
    let qcu = Arc::new(qcu);
    let mut handles = Vec::new();
    for g in 0..16u64 {
        let qcu = qcu.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..100u64 {
                let req = request(g * 100 + i, INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION);
                qcu.mark_request_sent(Some(&req));
                qcu.mark_request_completed(Some(&req));
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(0, qcu.get_for_component(QueryComponent::from("ingester")));
    assert_eq!(
        0,
        qcu.get_for_component(QueryComponent::from("store-gateway"))
    );
}

// Upstream: pkg/scheduler/query_component_utilization_test.go::TestQueryComponentUtilization_ObserveInflightRequests
#[test]
fn TestQueryComponentUtilization_ObserveInflightRequests() {
    let registry = prometheus::Registry::new();
    let metric = Arc::new(
        SummaryVec::new(
            SummaryOpts::new(
                "cortex_query_scheduler_querier_inflight_requests_test",
                "test",
            ),
            &["query_component"],
        )
        .unwrap(),
    );
    registry
        .register(Box::new(metric.as_ref().clone()))
        .unwrap();
    let qcu = QueryComponentUtilization::new(metric).unwrap();
    qcu.mark_request_sent(Some(&request(1, INGESTER_QUEUE_DIMENSION)));
    qcu.mark_request_sent(Some(&request(2, INGESTER_QUEUE_DIMENSION)));
    qcu.mark_request_sent(Some(&request(3, STORE_GATEWAY_QUEUE_DIMENSION)));
    qcu.observe_inflight_requests();

    let families = registry.gather();
    assert_eq!(1, families.len());
    let mut counts = std::collections::HashMap::new();
    for metric in families[0].get_metric() {
        for label in metric.get_label() {
            if label.get_name() == "query_component" {
                counts.insert(
                    label.get_value().to_string(),
                    metric.get_summary().get_sample_count(),
                );
            }
        }
    }
    assert_eq!(1, counts["ingester"]);
    assert_eq!(1, counts["store-gateway"]);

    qcu.observe_inflight_requests();
    let families = registry.gather();
    for metric in families[0].get_metric() {
        assert_eq!(2, metric.get_summary().get_sample_count());
    }
}

// Upstream: pkg/scheduler/query_component_utilization_test.go::TestQueryComponentFlags
#[test]
fn TestQueryComponentFlags() {
    let cases = [
        (INGESTER_QUEUE_DIMENSION, true, false),
        (STORE_GATEWAY_QUEUE_DIMENSION, false, true),
        (INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION, true, true),
        ("", true, true),
        ("garbage", true, true),
    ];
    for (component, ingester, store_gateway) in cases {
        assert_eq!((ingester, store_gateway), query_component_flags(component));
    }
}

struct LimitsOne;

impl Limits for LimitsOne {
    fn max_queriers_per_user(&self, _user: &str) -> i64 {
        1
    }
}

async fn scheduler_queue() -> Arc<SchedulerQueue> {
    let queue_length = GaugeVec::new(Opts::new("test_gauge", "test"), &["user"]).unwrap();
    let discarded = CounterVec::new(Opts::new("test_counter", "test"), &["user"]).unwrap();
    let enqueue =
        Histogram::with_opts(prometheus::HistogramOpts::new("test_histogram", "test")).unwrap();
    let inflight = Arc::new(
        SummaryVec::new(
            SummaryOpts::new("test_summary", "test"),
            &["query_component"],
        )
        .unwrap(),
    );
    let queue = new_scheduler_queue(
        5,
        Duration::ZERO,
        Arc::new(LimitsOne),
        queue_length,
        None,
        discarded,
        enqueue,
        inflight,
        None,
    )
    .unwrap();
    start_and_await_running(ServiceContext::background(), queue.as_ref())
        .await
        .unwrap();
    queue
}

// Upstream: pkg/scheduler/scheduler_queue_test.go::TestSchedulerQueue_EnqueueIntoReservation_AppliesMaxQueriersPerTenant
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueue_EnqueueIntoReservation_AppliesMaxQueriersPerTenant() {
    let sq = scheduler_queue().await;
    let (received_tx, mut received_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut conns = Vec::new();
    let mut tasks = Vec::new();
    for querier_id in ["querier-1", "querier-2"] {
        let conn = sq
            .await_register_querier_worker_conn(
                mimir_common::queue::ConsumerWorkerConn::new_unregistered(
                    mimir_common::queue::consumer_connections::ConsumerContext::background(),
                    querier_id,
                ),
            )
            .await
            .unwrap();
        conns.push(conn.clone());
        let sq = sq.clone();
        let received_tx = received_tx.clone();
        tasks.push(tokio::spawn(async move {
            let mut index = mimir_common::queue::first_tenant();
            loop {
                let (item, next, result) = sq
                    .await_request_for_querier(
                        mimir_common::queue::consumer_connections::ConsumerWorkerDequeueRequest::new(
                            conn.clone(),
                            index,
                        ),
                    )
                    .await;
                if result.is_err() {
                    return;
                }
                index = next;
                if item.is_some() {
                    let _ = received_tx.send(querier_id);
                }
            }
        }));
    }
    let mut receivers = std::collections::HashMap::new();
    for i in 0..10u64 {
        let key = ReservationKey {
            owner: "frontend-1".to_string(),
            id: i.to_string(),
        };
        sq.open_reservation(key.clone(), "tenant-a", "", 1, std::time::SystemTime::now())
            .await
            .unwrap();
        sq.enqueue_into_reservation(
            key.clone(),
            request(i, ""),
            std::time::SystemTime::now(),
            None,
        )
        .await
        .unwrap();
        let received = tokio::time::timeout(Duration::from_secs(5), received_rx.recv())
            .await
            .unwrap()
            .unwrap();
        *receivers.entry(received).or_insert(0usize) += 1;
        let _ = sq.complete_reservation(key).await.unwrap();
    }
    assert_eq!(1, receivers.len(), "{receivers:?}");
    for task in tasks {
        task.abort();
    }
    for conn in conns {
        sq.submit_unregister_querier_worker_conn(conn);
    }
    stop_and_await_terminated(ServiceContext::background(), sq.as_ref())
        .await
        .unwrap();
}
