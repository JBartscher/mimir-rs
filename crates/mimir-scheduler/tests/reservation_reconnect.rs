#![allow(clippy::unwrap_used)]
//! Admission ordering from pkg/scheduler/scheduler.go::frontendDisconnected.
#![allow(dead_code, unused_imports)]
mod support;
use mimir_proto::schedulerpb::{
    FrontendToScheduler, FrontendToSchedulerType, SchedulerToFrontendStatus,
};
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_waits_for_last_streams_pending_queue_close() {
    let test = setup_reservation_scheduler(|_| {}).await;
    let scheduler = &test.scheduler;
    let init = FrontendToScheduler {
        r#type: FrontendToSchedulerType::INIT as i32,
        frontend_address: "f".into(),
        ..Default::default()
    };
    scheduler.frontend_connected(&init).await.unwrap();
    let slots = TEST_MAX_OUTSTANDING_PER_TENANT;
    assert_eq!(
        scheduler
            .create_reservation("f", &reserve_message("first", "test", slots))
            .await
            .status,
        SchedulerToFrontendStatus::OK as i32
    );

    let mut close = Box::pin(scheduler.frontend_disconnected("f"));
    let mut reconnect = Box::pin(scheduler.frontend_connected(&init));
    let (_, ctx) = tokio::select! {
        biased;
        _ = &mut close => reconnect.await.unwrap(),
        result = &mut reconnect => {
            panic!("INIT overtook last-stream cleanup: {result:?}")
        }
    };
    assert_eq!(
        scheduler
            .create_reservation("f", &reserve_message("second", "test", slots))
            .await
            .status,
        SchedulerToFrontendStatus::OK as i32
    );
    scheduler
        .enqueue_request("f", &reserved_enqueue("second", "test", 42), &ctx)
        .await
        .unwrap();
}
