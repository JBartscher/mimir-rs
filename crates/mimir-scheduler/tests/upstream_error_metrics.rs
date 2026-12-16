#![allow(non_snake_case, dead_code, unused_imports)]

//! Upstream scheduler error-forwarding and metric tests.

mod support;

use std::sync::Arc;
use std::time::Duration;

use mimir_proto::httpgrpcpb::HttpRequest;
use mimir_proto::schedulerpb::{frontend_to_scheduler, SchedulerToFrontendStatus};
use mimir_scheduler::scheduler::Config;
use support::*;

async fn enqueue_on_frontend(
    test: &TestScheduler,
    frontend_addr: &str,
    query_id: u64,
    payload: frontend_to_scheduler::Payload,
) -> support::FrontendLoop {
    let (mut frontend, _) = init_frontend_loop(test, frontend_addr).await;
    frontend
        .send(mimir_proto::schedulerpb::FrontendToScheduler {
            r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::ENQUEUE as i32,
            query_id,
            user_id: "test".to_string(),
            payload: Some(payload),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    frontend
}

async fn verify_error_forward_metrics(registry: &prometheus::Registry, outcome: &str) {
    let expected = [
        ("frontend_disconnected", outcome == "frontend_disconnected"),
        ("frontend_not_waiting", outcome == "frontend_not_waiting"),
        ("other", outcome == "other"),
        ("success", outcome == "success"),
        ("unavailable", outcome == "unavailable"),
    ];
    for (candidate, nonzero) in expected {
        let want = if nonzero { 1.0 } else { 0.0 };
        wait_until(Duration::from_secs(5), || {
            metric_value(
                registry,
                "cortex_query_scheduler_frontend_error_forwards_total",
                &[("outcome", candidate)],
            ) == want
        })
        .await;
    }
    wait_until(Duration::from_secs(5), || {
        metric_value(
            registry,
            "cortex_query_scheduler_querier_request_failures_total",
            &[("user", "test")],
        ) == 1.0
    })
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerForwardsErrorToFrontend_HTTPPayload
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerForwardsErrorToFrontend_HTTPPayload() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let frontend = FrontendMock::start().await;
    let _frontend = enqueue_on_frontend(
        &test,
        &frontend.address,
        100,
        frontend_to_scheduler::Payload::HttpRequest(HttpRequest {
            method: "GET".to_string(),
            url: "/hello".to_string(),
            ..Default::default()
        }),
    )
    .await;
    let mut querier = init_querier_loop(&test, "querier-1").await;
    let _ = querier.recv().await.unwrap();
    querier.close_and_exhaust().await;

    wait_until(Duration::from_secs(2), || {
        frontend.http_response(100).is_some()
    })
    .await;
    let response = frontend.http_response(100).unwrap();
    assert_eq!(500, response.code);
    verify_error_forward_metrics(test.registry.as_ref().unwrap(), "success").await;
    wait_until(Duration::from_secs(2), || {
        test.scheduler
            .queue()
            .query_component_utilization()
            .get_for_component("ingester".to_string())
            == 0
    })
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerForwardsErrorToFrontend_ProtobufPayload
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerForwardsErrorToFrontend_ProtobufPayload() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let frontend = FrontendMock::start().await;
    let request = mimir_proto::schedulerpb::ProtobufRequest {
        payload: Some(mimir_proto::prost_types::Any {
            type_url: "http://my.types/some_request".to_string(),
            value: b"hello world".to_vec(),
        }),
        metadata: Vec::new(),
    };
    let _frontend = enqueue_on_frontend(
        &test,
        &frontend.address,
        100,
        frontend_to_scheduler::Payload::ProtobufRequest(request),
    )
    .await;
    let mut querier = init_querier_loop(&test, "querier-1").await;
    let _ = querier.recv().await.unwrap();
    querier.close_and_exhaust().await;

    wait_until(Duration::from_secs(2), || {
        frontend.grpc_response(100).is_some()
    })
    .await;
    let responses = frontend.grpc_response(100).unwrap();
    assert_eq!(1, responses.len());
    assert_eq!(100, responses[0].query_id);
    match responses[0].data.as_ref().unwrap() {
        mimir_proto::frontendv2pb::query_result_stream_request::Data::Error(error) => {
            assert_eq!(
                mimir_proto::cortexpb::QueryErrorType::Internal as i32,
                error.r#type
            );
            assert_eq!(
                "failed to receive response from querier 'querier-1': EOF",
                error.message
            );
        }
        other => panic!("expected error response, got {other:?}"),
    }
    verify_error_forward_metrics(test.registry.as_ref().unwrap(), "success").await;
    wait_until(Duration::from_secs(2), || {
        test.scheduler
            .queue()
            .query_component_utilization()
            .get_for_component("store-gateway".to_string())
            == 0
    })
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerForwardsErrorToFrontend_FrontendUnreachable
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerForwardsErrorToFrontend_FrontendUnreachable() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let _frontend = enqueue_on_frontend(
        &test,
        "frontend-12345",
        100,
        frontend_to_scheduler::Payload::HttpRequest(HttpRequest {
            method: "GET".to_string(),
            url: "/hello".to_string(),
            ..Default::default()
        }),
    )
    .await;
    let mut querier = init_querier_loop(&test, "querier-1").await;
    let _ = querier.recv().await.unwrap();
    querier.close_and_exhaust().await;

    wait_until(Duration::from_secs(2), || {
        metric_value(
            test.registry.as_ref().unwrap(),
            "cortex_query_scheduler_frontend_error_forwards_total",
            &[("outcome", "unavailable")],
        ) == 1.0
    })
    .await;
    verify_error_forward_metrics(test.registry.as_ref().unwrap(), "unavailable").await;
    wait_until(Duration::from_secs(2), || {
        test.scheduler
            .queue()
            .query_component_utilization()
            .get_for_component("ingester".to_string())
            == 0
    })
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerForwardsErrorToFrontend_FrontendNoLongerWaits
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerForwardsErrorToFrontend_FrontendNoLongerWaits() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let frontend_addr = start_rejecting_frontend(tonic::Status::failed_precondition(
        "query 100 not found, cancelled or response already received",
    ))
    .await;
    let request = mimir_proto::schedulerpb::ProtobufRequest {
        payload: Some(mimir_proto::prost_types::Any {
            type_url: "http://my.types/some_request".to_string(),
            value: b"hello world".to_vec(),
        }),
        metadata: Vec::new(),
    };
    let _frontend = enqueue_on_frontend(
        &test,
        &frontend_addr,
        100,
        frontend_to_scheduler::Payload::ProtobufRequest(request),
    )
    .await;
    let mut querier = init_querier_loop(&test, "querier-1").await;
    let _ = querier.recv().await.unwrap();
    querier.close_and_exhaust().await;

    wait_until(Duration::from_secs(2), || {
        metric_value(
            test.registry.as_ref().unwrap(),
            "cortex_query_scheduler_frontend_error_forwards_total",
            &[("outcome", "frontend_not_waiting")],
        ) == 1.0
    })
    .await;
    verify_error_forward_metrics(test.registry.as_ref().unwrap(), "frontend_not_waiting").await;
    wait_until(Duration::from_secs(2), || {
        test.scheduler
            .queue()
            .query_component_utilization()
            .get_for_component("ingester".to_string())
            == 0
    })
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerForwardErrorToFrontendWithCancelledRequestContext
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerForwardErrorToFrontendWithCancelledRequestContext() {
    for (cause, expected) in [
        ("frontend disconnected", "frontend_disconnected"),
        ("frontend cancelled query", "frontend_not_waiting"),
    ] {
        for payload in [
            frontend_to_scheduler::Payload::HttpRequest(HttpRequest::default()),
            frontend_to_scheduler::Payload::ProtobufRequest(
                mimir_proto::schedulerpb::ProtobufRequest::default(),
            ),
        ] {
            let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
            let ctx = mimir_scheduler::scheduler_request::RequestContext::new();
            if cause == "frontend disconnected" {
                ctx.cancel_frontend_disconnected();
            } else {
                ctx.cancel(cause.to_string());
            }
            let req = mimir_scheduler::scheduler_request::SchedulerRequest {
                frontend_addr: "127.0.0.1:1".to_string(),
                user_id: "test".to_string(),
                query_id: 1,
                root_query_id: String::new(),
                http_request: match &payload {
                    frontend_to_scheduler::Payload::HttpRequest(request) => Some(request.clone()),
                    _ => None,
                },
                protobuf_request: match &payload {
                    frontend_to_scheduler::Payload::ProtobufRequest(request) => {
                        Some(request.clone())
                    }
                    _ => None,
                },
                stats_enabled: false,
                additional_queue_dimensions: Vec::new(),
                enqueue_time: std::time::SystemTime::now(),
                dispatched: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                ctx: mimir_scheduler::scheduler_request::RequestContext::new(),
                queue_span: Arc::new(parking_lot::Mutex::new(None)),
                parent_span_context: Default::default(),
                reservation: Arc::new(parking_lot::Mutex::new(None)),
            };
            test.scheduler
                .forward_error_to_frontend_for_test(&ctx, &req, "querier failed")
                .await;
            for outcome in [
                "frontend_disconnected",
                "frontend_not_waiting",
                "other",
                "success",
                "unavailable",
            ] {
                assert_eq!(
                    if outcome == expected { 1.0 } else { 0.0 },
                    metric_value(
                        test.registry.as_ref().unwrap(),
                        "cortex_query_scheduler_frontend_error_forwards_total",
                        &[("outcome", outcome)]
                    ),
                    "{outcome}"
                );
            }
        }
    }
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerLogsRejectedSubRequestWithRootQueryID
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerLogsRejectedSubRequestWithRootQueryID() {
    const ROOT_QUERY_ID: &str = "3f2b7c14-9d5a-4e61-8b0f-6a2c9d4e7f10";
    for (reported, expect_logged) in [(ROOT_QUERY_ID, true), ("", false)] {
        let logs = Arc::new(support::LogBuffer::default());
        let test = setup_scheduler_with_logger(None, logs.clone(), |_| {}).await;
        for i in 0..TEST_MAX_OUTSTANDING_PER_TENANT as u64 {
            let (mut frontend, _) = init_frontend_loop(&test, &format!("frontend-{i}")).await;
            let mut msg = enqueue_message(i, "test", HttpRequest::default());
            msg.root_query_id = reported.to_string();
            frontend.send(msg).await.unwrap();
            assert_eq!(
                SchedulerToFrontendStatus::OK as i32,
                frontend.recv().await.unwrap().status
            );
            std::mem::forget(frontend);
        }
        let (mut frontend, _) = init_frontend_loop(&test, "extra-frontend").await;
        let mut msg = enqueue_message(9999, "test", HttpRequest::default());
        msg.root_query_id = reported.to_string();
        frontend.send(msg).await.unwrap();
        assert_eq!(
            SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32,
            frontend.recv().await.unwrap().status
        );
        wait_until(Duration::from_secs(1), || {
            logs.contents()
                .contains("rejected request because the tenant has too many outstanding requests")
        })
        .await;
        let logs = logs.contents();
        assert!(logs.contains("query_id=9999"), "{logs}");
        assert!(logs.contains("user=test"), "{logs}");
        if expect_logged {
            assert!(
                logs.contains(&format!("root_query_id={ROOT_QUERY_ID}")),
                "{logs}"
            );
        } else {
            assert!(!logs.contains("root_query_id"), "{logs}");
        }
        drain_scheduler(&test.scheduler).await;
    }
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerRequestErrorMetricsCleanup
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerRequestErrorMetricsCleanup() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    test.scheduler
        .metrics()
        .cancelled_requests
        .with_label_values(&["test", "queued", "frontend_cancelled"])
        .inc();
    test.scheduler
        .metrics()
        .cancelled_requests
        .with_label_values(&["test", "dispatched", "frontend_disconnected"])
        .inc();
    test.scheduler
        .metrics()
        .cancelled_requests
        .with_label_values(&["another", "queued", "frontend_cancelled"])
        .inc();
    test.scheduler
        .metrics()
        .querier_request_failures
        .with_label_values(&["test"])
        .inc();
    test.scheduler
        .metrics()
        .querier_request_failures
        .with_label_values(&["another"])
        .inc();
    test.scheduler.cleanup_metrics_for_inactive_user("test");
    assert_eq!(
        0.0,
        metric_value(
            reg,
            "cortex_query_scheduler_cancelled_requests_total",
            &[("user", "test")]
        )
    );
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_cancelled_requests_total",
            &[
                ("user", "another"),
                ("stage", "queued"),
                ("reason", "frontend_cancelled")
            ]
        )
    );
    assert_eq!(
        0.0,
        metric_value(
            reg,
            "cortex_query_scheduler_querier_request_failures_total",
            &[("user", "test")]
        )
    );
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_querier_request_failures_total",
            &[("user", "another")]
        )
    );
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueMetrics
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueMetrics() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    for (query_id, user) in [(1, "test"), (1, "another")] {
        frontend
            .send(enqueue_message(query_id, user, HttpRequest::default()))
            .await
            .unwrap();
        assert_eq!(
            SchedulerToFrontendStatus::OK as i32,
            frontend.recv().await.unwrap().status
        );
    }
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_queue_length",
            &[("user", "test")]
        )
    );
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_queue_length",
            &[("user", "another")]
        )
    );
    test.scheduler.cleanup_metrics_for_inactive_user("test");
    assert_eq!(
        0.0,
        metric_value(
            reg,
            "cortex_query_scheduler_queue_length",
            &[("user", "test")]
        )
    );
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_queue_length",
            &[("user", "another")]
        )
    );
    drain_scheduler(&test.scheduler).await;
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enqueue_after_inactive_user_cleanup_updates_the_registered_queue_length() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    frontend
        .send(enqueue_message(1, "test", HttpRequest::default()))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_queue_length",
            &[("user", "test")]
        )
    );

    test.scheduler.cleanup_metrics_for_inactive_user("test");
    assert_eq!(
        0.0,
        metric_value(
            reg,
            "cortex_query_scheduler_queue_length",
            &[("user", "test")]
        )
    );

    frontend
        .send(enqueue_message(2, "test", HttpRequest::default()))
        .await
        .unwrap();
    assert_eq!(
        SchedulerToFrontendStatus::OK as i32,
        frontend.recv().await.unwrap().status
    );
    assert!(
        metric_value(
            reg,
            "cortex_query_scheduler_queue_length",
            &[("user", "test")]
        ) >= 1.0,
        "the enqueue after cleanup must update the registered gauge, not a detached handle"
    );
    drain_scheduler(&test.scheduler).await;
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerMaxQueueLengthMetric
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerMaxQueueLengthMetric() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |cfg| {
        cfg.max_queue_length_metric_enabled = true;
    })
    .await;
    assert!(test.scheduler.metrics().max_queue_length.is_some());
    let reg = test.registry.as_ref().unwrap();
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-12345").await;
    for (query_id, user) in [(1, "test"), (1, "another")] {
        frontend
            .send(enqueue_message(query_id, user, HttpRequest::default()))
            .await
            .unwrap();
        assert_eq!(
            SchedulerToFrontendStatus::OK as i32,
            frontend.recv().await.unwrap().status
        );
    }
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_max_queue_length",
            &[("user", "test")]
        )
    );
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_max_queue_length",
            &[("user", "another")]
        )
    );
    test.scheduler.cleanup_metrics_for_inactive_user("test");
    assert_eq!(
        0.0,
        metric_value(
            reg,
            "cortex_query_scheduler_max_queue_length",
            &[("user", "test")]
        )
    );
    assert_eq!(
        1.0,
        metric_value(
            reg,
            "cortex_query_scheduler_max_queue_length",
            &[("user", "another")]
        )
    );
    drain_scheduler(&test.scheduler).await;
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerMaxQueueLengthMetricDisabled
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerMaxQueueLengthMetricDisabled() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |cfg| {
        cfg.max_queue_length_metric_enabled = false;
    })
    .await;
    assert!(test.scheduler.metrics().max_queue_length.is_none());
    assert!(metric_family(
        test.registry.as_ref().unwrap(),
        "cortex_query_scheduler_max_queue_length"
    )
    .is_none());
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerMaxOutstandingRequestsPerTenantMetric
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerMaxOutstandingRequestsPerTenantMetric() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    assert_eq!(
        TEST_MAX_OUTSTANDING_PER_TENANT as f64,
        metric_value(
            test.registry.as_ref().unwrap(),
            "cortex_query_scheduler_max_outstanding_requests_per_tenant",
            &[]
        )
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQuerierMetrics
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQuerierMetrics() {
    let test = setup_scheduler(Some(Arc::new(prometheus::Registry::new())), |_| {}).await;
    let reg = test.registry.as_ref().unwrap();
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

    wait_until(Duration::from_secs(1), || {
        metric_value(reg, "cortex_query_scheduler_queue_max_wait_seconds", &[]) > 0.0
    })
    .await;

    let querier = init_querier_loop(&test, "querier-1").await;
    wait_until(Duration::from_secs(1), || {
        metric_value(reg, "cortex_query_scheduler_connected_querier_clients", &[]) == 1.0
    })
    .await;
    wait_until(Duration::from_secs(1), || {
        metric_value(reg, "cortex_query_scheduler_queue_max_wait_seconds", &[]) == 0.0
    })
    .await;
    querier.close_and_exhaust().await;
    wait_until(Duration::from_secs(1), || {
        metric_value(reg, "cortex_query_scheduler_connected_querier_clients", &[]) == 0.0
    })
    .await;
    wait_until(Duration::from_secs(1), || {
        metric_value(reg, "cortex_query_scheduler_queue_max_wait_seconds", &[]) == 0.0
    })
    .await;
    assert!(metric_family(reg, "cortex_query_scheduler_queue_duration_seconds").is_some());
    assert_eq!(
        1,
        histogram_sample_count(reg, "cortex_query_scheduler_queue_duration_seconds")
    );
    mimir_common::services::stop_and_await_terminated(
        mimir_common::services::ServiceContext::background(),
        test.scheduler.as_ref(),
    )
    .await
    .unwrap();
}

#[allow(dead_code)]
fn _assert_config_default(cfg: Config) {
    assert_eq!(100, cfg.max_outstanding_per_tenant);
}
