#![allow(clippy::unwrap_used)]
//! Wire tests based on pkg/scheduler/scheduler_test.go::TestSchedulerBasicEnqueue_HTTPPayload.

mod support;

use std::sync::Arc;

use mimir_config::ServerConfig;
use mimir_proto::httpgrpcpb::HttpRequest;
use mimir_proto::schedulerpb::SchedulerToFrontendStatus;
use support::*;

#[tokio::test]
async fn default_frontend_loop_accepts_larger_than_four_mib() {
    let test = setup_scheduler(None, |_| {}).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend").await;
    frontend
        .send(enqueue_message(
            1,
            "test",
            HttpRequest {
                body: vec![0x42; 5 << 20].into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        frontend.recv().await.unwrap().status,
        SchedulerToFrontendStatus::OK as i32
    );
}

#[tokio::test]
async fn server_receive_and_send_limits_are_independent() {
    let cfg = ServerConfig {
        grpc_server_max_recv_msg_size: 256,
        grpc_server_max_send_msg_size: 32,
        ..Default::default()
    };
    let test = setup_scheduler_with_transport(None, Arc::new(NopLogger), |_| {}, Some(&cfg)).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend").await;
    // Below max_recv, above max_send when the scheduler forwards it to a querier.
    frontend
        .send(enqueue_message(
            1,
            "test",
            HttpRequest {
                body: vec![0x42; 96].into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        frontend.recv().await.unwrap().status,
        SchedulerToFrontendStatus::OK as i32
    );
    let mut querier = init_querier_loop(&test, "querier").await;
    let err = querier.recv().await.unwrap_err();
    assert!(err.message().contains("32"), "{err}");

    frontend
        .send(enqueue_message(
            2,
            "test",
            HttpRequest {
                body: vec![0x42; 300].into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    let err = frontend.recv().await.unwrap_err();
    assert!(err.message().contains("256"), "{err}");
}
