//! Admission ordering from pkg/scheduler/scheduler.go::frontendDisconnected.
#![allow(dead_code, unused_imports)]
mod support;
use mimir_proto::schedulerpb::{
    FrontendToScheduler, FrontendToSchedulerType, SchedulerToFrontendStatus,
};
use support::*;

#[test]
fn reconnect_waits_for_last_streams_pending_queue_close() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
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

            // Hold the only blocking thread; the queue close is submitted but cannot run.
            let (ready, started) = tokio::sync::oneshot::channel();
            let (release, gate) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                ready.send(()).unwrap();
                let _ = gate.recv();
            });
            started.await.unwrap();
            let mut close = Box::pin(scheduler.frontend_disconnected("f"));
            assert!(futures::poll!(&mut close).is_pending());
            let mut reconnect = Box::pin(scheduler.frontend_connected(&init));
            assert!(
                futures::poll!(&mut reconnect).is_pending(),
                "INIT overtook last-stream cleanup"
            );
            drop(close); // Even losing the disconnect task cannot release admission prematurely.
            assert!(futures::poll!(&mut reconnect).is_pending());
            drop(release);
            blocker.await.unwrap();
            let (_, ctx) = reconnect.await.unwrap();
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
        });
}
