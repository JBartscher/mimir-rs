#![allow(clippy::unwrap_used)]
//! Scheduler worker handoff regressions (pkg/scheduler/scheduler.go).
#![allow(dead_code, unused_imports)]
mod support;
use mimir_common::queue::{
    consumer_connections::{ConsumerContext, ConsumerWorkerDequeueRequest},
    first_tenant, ConsumerWorkerConn,
};
use std::time::Duration;
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_after_dispatch_does_not_lose_an_admitted_subrequest() {
    let test = setup_reservation_scheduler(|_| {}).await;
    let callback = FrontendMock::start().await;
    let (mut frontend, _) = init_frontend_loop(&test, &callback.address).await;
    let queue = test.scheduler.queue();
    let conn = queue
        .await_register_querier_worker_conn(ConsumerWorkerConn::new_unregistered(
            ConsumerContext::background(),
            "worker",
        ))
        .await
        .unwrap();
    let mut waiting = Box::pin(
        queue.await_request_for_querier(ConsumerWorkerDequeueRequest::new(
            conn.clone(),
            first_tenant(),
        )),
    );
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(
        send_frontend_message(&mut frontend, reserve_message("r", "test", 1))
            .await
            .status,
        0
    );
    assert_eq!(
        send_frontend_message(&mut frontend, reserved_enqueue("r", "test", 91))
            .await
            .status,
        0
    );
    let request = pending_request_from(&test.scheduler, &callback.address, 91);
    let reservation = request.reservation().unwrap();
    wait_until(Duration::from_secs(2), || queue.is_empty()).await;
    // EOF wins select after the dispatcher has committed, before the worker polls again.
    drop(waiting);
    queue.submit_unregister_querier_worker_conn(conn);
    wait_until(Duration::from_secs(2), || {
        callback.http_response(91).is_some()
    })
    .await;
    assert_eq!(callback.http_response(91).unwrap().code, 500);
    verify_no_pending(&test.scheduler).await;
    assert_eq!(
        reservation
            .inflight
            .load(std::sync::atomic::Ordering::Acquire),
        0
    );
}
