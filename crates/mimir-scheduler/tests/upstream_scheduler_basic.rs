#![allow(clippy::unwrap_used)]
#![allow(non_snake_case, dead_code, unused_imports)]

//! Upstream scheduler tests (basic enqueue, cancellation, shutdown, metrics).

mod support;

use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::Service;
use mimir_proto::httpgrpcpb::HttpRequest;
use mimir_proto::schedulerpb::SchedulerToFrontendStatus;
use mimir_scheduler::scheduler::{
    cancel_reason, frontend_error_forward_outcome, queue_error_response,
};
use mimir_scheduler::scheduler_request::RequestContext;
use support::*;

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerBasicEnqueue_HTTPPayload
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerBasicEnqueue_HTTPPayload() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    frontend
        .send(enqueue_message(
            1,
            "test",
            HttpRequest {
                method: "GET".to_string(),
                url: "/hello".to_string(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    let response = frontend.recv().await.unwrap();
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);

    let mut querier = init_querier_loop(&test, "querier-1").await;
    let msg = querier.recv().await.unwrap();
    assert_eq!(1, msg.query_id);
    assert_eq!("frontend-12345", msg.frontend_address);
    let request = msg.payload.unwrap();
    match request {
        mimir_proto::schedulerpb::scheduler_to_querier::Payload::HttpRequest(request) => {
            assert_eq!("GET", request.method);
            assert_eq!("/hello", request.url);
        }
        _ => panic!("expected HTTP request"),
    }
    assert!(msg.stats_enabled);
    assert!(msg.queue_time_nanos > 0);
    finish_query(&mut querier).await;
    verify_no_pending(&test.scheduler).await;

    let reg = test.registry.as_ref().unwrap();
    eprintln!(
        "METRIC NAMES: {:?}",
        reg.gather()
            .iter()
            .map(|f| f.get_name())
            .collect::<Vec<_>>()
    );
    for outcome in [
        "success",
        "frontend_not_waiting",
        "frontend_disconnected",
        "unavailable",
        "other",
    ] {
        assert_eq!(
            0.0,
            metric_value(
                reg,
                "cortex_query_scheduler_frontend_error_forwards_total",
                &[("outcome", outcome)]
            )
        );
    }
    assert_eq!(
        0.0,
        metric_value(
            reg,
            "cortex_query_scheduler_querier_request_failures_total",
            &[("user", "test")]
        )
    );
    assert_eq!(
        0.0,
        test.scheduler
            .queue()
            .query_component_utilization()
            .get_for_component("ingester".to_string()) as f64
    );
    assert_eq!(
        0.0,
        test.scheduler
            .queue()
            .query_component_utilization()
            .get_for_component("store-gateway".to_string()) as f64
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerBasicEnqueue_ProtobufPayload
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerBasicEnqueue_ProtobufPayload() {
    let test = setup_scheduler(None, |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    let request = mimir_proto::schedulerpb::ProtobufRequest {
        payload: Some(mimir_proto::prost_types::Any {
            type_url: "http://my.types/some_request".to_string(),
            value: b"hello world".to_vec(),
        }),
        metadata: Vec::new(),
    };
    frontend
        .send(protobuf_enqueue_message(1, "test", request.clone()))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );

    let mut querier = init_querier_loop(&test, "querier-1").await;
    let msg = querier.recv().await.unwrap();
    assert_eq!(1, msg.query_id);
    assert_eq!("frontend-12345", msg.frontend_address);
    match msg.payload.unwrap() {
        mimir_proto::schedulerpb::scheduler_to_querier::Payload::ProtobufRequest(actual) => {
            assert_eq!(request, actual);
        }
        _ => panic!("expected protobuf request"),
    }
    assert!(msg.stats_enabled);
    assert!(msg.queue_time_nanos > 0);
    finish_query(&mut querier).await;
    verify_no_pending(&test.scheduler).await;
    assert_eq!(
        0,
        test.scheduler
            .queue()
            .query_component_utilization()
            .get_for_component("ingester".to_string())
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerRootQueryIDPropagatedToQuerier
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerRootQueryIDPropagatedToQuerier() {
    const ROOT_QUERY_ID: &str = "3f2b7c14-9d5a-4e61-8b0f-6a2c9d4e7f10";
    for (reported, expected, expected_fields) in [
        (
            ROOT_QUERY_ID,
            ROOT_QUERY_ID,
            vec![
                "user".to_string(),
                "test".to_string(),
                "query_id".to_string(),
                "1".to_string(),
                "root_query_id".to_string(),
                ROOT_QUERY_ID.to_string(),
            ],
        ),
        (
            "",
            "",
            vec![
                "user".to_string(),
                "test".to_string(),
                "query_id".to_string(),
                "1".to_string(),
            ],
        ),
    ] {
        let test = setup_scheduler(None, |_| {}).await;
        let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
        let mut msg = enqueue_message(1, "test", HttpRequest::default());
        msg.root_query_id = reported.to_string();
        frontend.send(msg).await.unwrap();
        assert_eq!(
            SchedulerToFrontendStatus::OK as i32,
            frontend.recv().await.unwrap().status
        );
        let mut querier = init_querier_loop(&test, "querier-1").await;
        let msg = querier.recv().await.unwrap();
        assert_eq!(1, msg.query_id);
        assert_eq!(expected, msg.root_query_id);

        let req = mimir_scheduler::scheduler_request::SchedulerRequest {
            frontend_addr: "frontend-12345".to_string(),
            user_id: "test".to_string(),
            query_id: 1,
            root_query_id: reported.to_string(),
            http_request: Some(HttpRequest::default()),
            protobuf_request: None,
            stats_enabled: false,
            additional_queue_dimensions: Vec::new(),
            enqueue_time: std::time::SystemTime::now(),
            dispatched: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            ctx: RequestContext::new(),
            queue_span: Arc::new(parking_lot::Mutex::new(None)),
            parent_span_context: Default::default(),
            reservation: Arc::new(parking_lot::Mutex::new(None)),
        };
        assert_eq!(expected_fields, req.log_fields());
        finish_query(&mut querier).await;
        verify_no_pending(&test.scheduler).await;
        assert_eq!(
            0,
            test.scheduler
                .queue()
                .query_component_utilization()
                .get_for_component("ingester".to_string())
        );
    }
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerEnqueueWithCancel
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerEnqueueWithCancel() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    frontend
        .send(enqueue_message(
            1,
            "test",
            HttpRequest {
                method: "GET".to_string(),
                url: "/hello".to_string(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    frontend
        .send(mimir_proto::schedulerpb::FrontendToScheduler {
            r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::CANCEL as i32,
            query_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );

    let mut querier = init_querier_loop(&test, "querier-1").await;
    assert!(querier
        .recv_timeout(Duration::from_millis(500))
        .await
        .is_none());
    verify_no_pending(&test.scheduler).await;
    assert_eq!(
        1.0,
        metric_value(
            test.registry.as_ref().unwrap(),
            "cortex_query_scheduler_cancelled_requests_total",
            &[
                ("user", "test"),
                ("stage", "queued"),
                ("reason", "frontend_cancelled")
            ]
        )
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerEnqueueByMultipleFrontendsWithCancel
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerEnqueueByMultipleFrontendsWithCancel() {
    let test = setup_scheduler(None, |_| {}).await;
    let (mut frontend1, _) = init_frontend_loop(&test, "frontend-1").await;
    let (mut frontend2, _) = init_frontend_loop(&test, "frontend-2").await;
    frontend1
        .send(enqueue_message(
            1,
            "test",
            HttpRequest {
                method: "GET".to_string(),
                url: "/hello1".to_string(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend1.recv().await.unwrap().status
    );
    frontend2
        .send(enqueue_message(
            1,
            "test",
            HttpRequest {
                method: "GET".to_string(),
                url: "/hello2".to_string(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend2.recv().await.unwrap().status
    );
    frontend1
        .send(mimir_proto::schedulerpb::FrontendToScheduler {
            r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::CANCEL as i32,
            query_id: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend1.recv().await.unwrap().status
    );

    let mut querier = init_querier_loop(&test, "querier-1").await;
    let msg = querier.recv().await.unwrap();
    assert_eq!(1, msg.query_id);
    assert_eq!("frontend-2", msg.frontend_address);
    finish_query(&mut querier).await;
    assert!(querier
        .recv_timeout(Duration::from_millis(500))
        .await
        .is_none());
    verify_no_pending(&test.scheduler).await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerEnqueueWithFrontendDisconnect
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerEnqueueWithFrontendDisconnect() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    frontend
        .send(enqueue_message(
            1,
            "test",
            HttpRequest {
                method: "GET".to_string(),
                url: "/hello".to_string(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    for _ in 0..100 {
        if test.scheduler.get_connected_frontend_clients_metric() == 1.0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(1.0, test.scheduler.get_connected_frontend_clients_metric());
    frontend.close_and_exhaust().await;
    for _ in 0..200 {
        if test.scheduler.get_connected_frontend_clients_metric() == 0.0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(0.0, test.scheduler.get_connected_frontend_clients_metric());

    let mut querier = init_querier_loop(&test, "querier-1").await;
    assert!(querier
        .recv_timeout(Duration::from_millis(500))
        .await
        .is_none());
    verify_no_pending(&test.scheduler).await;
    assert_eq!(
        1.0,
        metric_value(
            test.registry.as_ref().unwrap(),
            "cortex_query_scheduler_cancelled_requests_total",
            &[
                ("user", "test"),
                ("stage", "queued"),
                ("reason", "frontend_disconnected")
            ]
        )
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestCancelRequestInProgress_QuerierFinishesBeforeObservingCancellation
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestCancelRequestInProgress_QuerierFinishesBeforeObservingCancellation() {
    let test = setup_scheduler(None, |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    frontend
        .send(enqueue_message(1, "test", HttpRequest::default()))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    let mut querier = init_querier_loop(&test, "querier-1").await;
    let _ = querier.recv().await.unwrap();
    frontend.close_and_exhaust().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(querier
        .send(mimir_proto::schedulerpb::QuerierToScheduler::default())
        .await
        .is_err());
    verify_no_pending(&test.scheduler).await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestCancelRequestInProgress_QuerierObservesCancellation
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestCancelRequestInProgress_QuerierObservesCancellation() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    frontend
        .send(enqueue_message(1, "test", HttpRequest::default()))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    let mut querier = init_querier_loop(&test, "querier-1").await;
    let _ = querier.recv().await.unwrap();
    frontend.close_and_exhaust().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let err = querier.recv().await.unwrap_err();
    eprintln!("CANCEL ERR: {err:?}");
    assert_eq!(tonic::Code::Cancelled, err.code());
    verify_no_pending(&test.scheduler).await;
    assert_eq!(
        1.0,
        metric_value(
            test.registry.as_ref().unwrap(),
            "cortex_query_scheduler_cancelled_requests_total",
            &[
                ("user", "test"),
                ("stage", "dispatched"),
                ("reason", "frontend_disconnected")
            ]
        )
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestTracingContext
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestTracingContext() {
    let test = setup_scheduler(None, |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    let mut request = HttpRequest {
        method: "GET".to_string(),
        url: "/hello".to_string(),
        ..Default::default()
    };
    request.headers.push(mimir_proto::httpgrpcpb::Header {
        key: "traceparent".to_string(),
        values: vec!["00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()],
    });
    frontend
        .send(enqueue_message(1, "test", request))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    let pending = pending_request_from(&test.scheduler, "frontend-12345", 1);
    assert!(pending.parent_span_context.is_valid());
    assert_eq!(
        "0af7651916cd43dd8448eb211c80319c",
        pending.parent_span_context.trace_id_hex()
    );
    drain_scheduler(&test.scheduler).await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerShutdown_FrontendLoop
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerShutdown_FrontendLoop() {
    let test = setup_scheduler(None, |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
    frontend
        .send(enqueue_message(1, "test", HttpRequest::default()))
        .await
        .unwrap();
    let response = frontend.recv().await.unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
        response.status
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerShutdown_QuerierLoop
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerShutdown_QuerierLoop() {
    let test = setup_scheduler(None, |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    frontend
        .send(enqueue_message(1, "test", HttpRequest::default()))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    let mut querier = init_querier_loop(&test, "querier-1").await;
    let _ = querier.recv().await.unwrap();
    drain_scheduler(&test.scheduler).await;
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
    let err = querier.recv().await.unwrap_err();
    assert_eq!(tonic::Code::Cancelled, err.code());
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerShutdown_PendingRequests
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerShutdown_PendingRequests() {
    let test = setup_scheduler(None, |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    for id in [1, 2] {
        frontend
            .send(enqueue_message(id, "test", HttpRequest::default()))
            .await
            .unwrap();
        assert_eq!(
            SchedulerToFrontendStatus::OK as i32,
            frontend.recv().await.unwrap().status
        );
    }
    let mut querier = init_querier_loop(&test, "querier-1").await;
    let first = querier.recv().await.unwrap();
    assert_eq!(1, first.query_id);
    test.scheduler.stop_async();
    finish_query(&mut querier).await;
    let second = querier.recv().await.unwrap();
    assert_eq!(2, second.query_id);
    assert!(test.scheduler.queue().is_empty());
    finish_query(&mut querier).await;
    assert!(querier.recv().await.is_err());
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerShutdown_Empty
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerShutdown_Empty() {
    let test = setup_scheduler(None, |_| {}).await;
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerMaxOutstandingRequests
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerMaxOutstandingRequests() {
    let test = setup_scheduler(None, |_| {}).await;
    for i in 0..TEST_MAX_OUTSTANDING_PER_TENANT as u64 {
        let (mut frontend, _) = init_frontend_loop(&test, &format!("frontend-{i}")).await;
        frontend
            .send(enqueue_message(i, "test", HttpRequest::default()))
            .await
            .unwrap();
        assert_eq!(
            SchedulerToFrontendStatus::OK as i32,
            frontend.recv().await.unwrap().status
        );
        std::mem::forget(frontend);
    }
    let (mut frontend, _) = init_frontend_loop(&test, "extra-frontend").await;
    let mut request = enqueue_message(0, "test", HttpRequest::default());
    request.root_query_id = "b81d4fae-7dec-41d1-b2fb-00a0c91e6bf6".to_string();
    frontend.send(request).await.unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32,
        frontend.recv().await.unwrap().status
    );
    drain_scheduler(&test.scheduler).await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestFrontendErrorForwardOutcome
#[test]
fn TestFrontendErrorForwardOutcome() {
    let cancelled = RequestContext::new();
    cancelled.cancel("frontend cancelled query".to_string());
    let disconnected = RequestContext::new();
    disconnected.cancel_frontend_disconnected();
    let cases = [
        (
            tonic::Status::failed_precondition("not found"),
            &RequestContext::new(),
            "frontend_not_waiting",
        ),
        (
            tonic::Status::cancelled("context canceled"),
            &cancelled,
            "frontend_not_waiting",
        ),
        (
            tonic::Status::cancelled("context canceled"),
            &disconnected,
            "frontend_disconnected",
        ),
        (
            tonic::Status::cancelled("stream closed"),
            &RequestContext::new(),
            "other",
        ),
        (
            tonic::Status::unavailable("connection refused"),
            &RequestContext::new(),
            "unavailable",
        ),
        (
            tonic::Status::deadline_exceeded("deadline"),
            &RequestContext::new(),
            "other",
        ),
        (
            tonic::Status::unknown("EOF"),
            &RequestContext::new(),
            "other",
        ),
    ];
    for (err, ctx, expected) in cases {
        assert_eq!(expected, frontend_error_forward_outcome(ctx, &err));
    }
    assert_eq!("frontend_cancelled", cancel_reason(&RequestContext::new()));
    assert_eq!("frontend_disconnected", cancel_reason(&disconnected));
}

// Upstream: pkg/scheduler/scheduler_test.go::TestQueueErrorResponse
#[test]
fn TestQueueErrorResponse() {
    use mimir_common::queue::{QueueError, ReservationRejectedError};
    let cases: Vec<(Option<QueueError>, SchedulerToFrontendStatus, &str)> = vec![
        (None, SchedulerToFrontendStatus::OK, ""),
        (
            Some(QueueError::Stopped),
            SchedulerToFrontendStatus::SHUTTING_DOWN,
            "",
        ),
        (
            Some(QueueError::TooManyRequests),
            SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT,
            "",
        ),
        (
            Some(QueueError::ReservationRejected(ReservationRejectedError {
                requested: 0,
                queued: 0,
                idle: 0,
                max_tenant_queue_size: 0,
            })),
            SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT,
            "",
        ),
        (
            Some(QueueError::Other("boom".to_string())),
            SchedulerToFrontendStatus::ERROR,
            "boom",
        ),
        (
            Some(QueueError::Other("wrapped: queue is stopped".to_string())),
            SchedulerToFrontendStatus::SHUTTING_DOWN,
            "",
        ),
        (
            Some(QueueError::Other(
                "wrapped: too many outstanding requests".to_string(),
            )),
            SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT,
            "",
        ),
        (
            Some(QueueError::ReservationNotFound),
            SchedulerToFrontendStatus::RESERVATION_NOT_FOUND,
            "no reservation is open with this ID",
        ),
        (
            Some(QueueError::Other(format!(
                "wrapped: {}",
                QueueError::ReservationNotFound
            ))),
            SchedulerToFrontendStatus::RESERVATION_NOT_FOUND,
            "wrapped: no reservation is open with this ID",
        ),
    ];
    for (error, expected_status, expected_error) in cases {
        let response = queue_error_response(error.as_ref());
        assert_eq!(expected_status as i32, response.status);
        assert_eq!(expected_error, response.error);
    }
}
