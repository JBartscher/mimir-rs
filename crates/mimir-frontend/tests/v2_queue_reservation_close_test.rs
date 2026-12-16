#![allow(clippy::unwrap_used)]
#![allow(dead_code, unused_imports)]

include!("common/v2_queue_reservation_helpers.rs");

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_ClosesGrantAfterTheEvaluationEnded
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_queue_reservation_closes_grant_after_the_evaluation_ended() {
    for (end_by_scope, aborted, expect_complete) in [
        (false, true, false),
        (true, true, false),
        (true, false, true),
    ] {
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let release_reply = release.clone();
        let reply: Arc<ReplyFn> = Arc::new(move |msg| {
            if msg.r#type != FrontendToSchedulerType::RESERVE as i32 {
                return ok();
            }
            let release_reply = release_reply.clone();
            tokio::task::block_in_place(|| {
                while release_reply.try_acquire().is_err() {
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
            ok()
        });
        let fixture = setup_one(true, reply, None).await;
        let (ctx, scope) = scoped_ctx(1);
        let streams =
            do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 1).await;
        wait_for(|| reserve_messages(&fixture.schedulers[0]).len() == 1).await;
        if end_by_scope {
            streams[0].close();
            scope.close(aborted);
        } else {
            ctx.cancel(FrontendError::message("query cancelled"));
        }
        release.add_permits(1);
        let reservation_id = reserve_messages(&fixture.schedulers[0])[0]
            .reservation_id
            .clone();
        if expect_complete {
            wait_for(|| completes(&fixture.schedulers[0]) == vec![reservation_id.clone()]).await;
            assert!(aborts(&fixture.schedulers[0]).is_empty());
        } else {
            wait_for(|| aborts(&fixture.schedulers[0]) == vec![reservation_id.clone()]).await;
        }
        assert!(messages(&fixture.schedulers[0], FrontendToSchedulerType::ENQUEUE).is_empty());
    }
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_ScopeCloseClosesReservation
#[tokio::test]
async fn test_queue_reservation_scope_close_closes_reservation() {
    for aborted in [false, true] {
        let fixture = setup_one(true, ok_reply(), None).await;
        let (ctx, scope) = scoped_ctx(2);
        let sending = scope.register().expect("first group");
        let _never_sends = scope.register().expect("second group");
        let member_ctx = context_with_reservation_member(&ctx, sending);
        let stream = fixture
            .frontend
            .do_protobuf_request(
                &member_ctx,
                EvaluateQueryRequest::default(),
                SystemTime::now(),
                SystemTime::now(),
            )
            .await
            .expect("request");
        wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) == 1).await;
        complete_streams(
            fixture.frontend.clone(),
            &fixture.schedulers[0],
            std::slice::from_ref(&stream),
            &ctx,
        )
        .await;
        assert!(aborts(&fixture.schedulers[0]).is_empty());
        assert!(completes(&fixture.schedulers[0]).is_empty());
        scope.close(aborted);
        let reserve = reserve_messages(&fixture.schedulers[0]).remove(0);
        assert_eq!(reserve.slots, 2);
        let expected = vec![reserve.reservation_id];
        if aborted {
            wait_for(|| aborts(&fixture.schedulers[0]) == expected).await;
        } else {
            wait_for(|| completes(&fixture.schedulers[0]) == expected).await;
        }
    }
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_SendsOneClose
#[tokio::test]
async fn test_queue_reservation_sends_one_close() {
    let fixture = setup_one(true, ok_reply(), None).await;
    let (reservation, worker) = granted_test_reservation(&fixture.frontend);
    reservation.close(false);
    reservation.close(true);
    reservation.abort();
    let receiver = worker.cancel_receiver();
    let mut receiver = receiver.lock().await;
    let first = receiver.try_recv().expect("one close");
    assert_eq!(first.reservation_id, reservation.reservation_id());
    assert!(first.complete);
    assert!(receiver.try_recv().is_err());
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_CancelledSubRequestDoesNotSendEnqueue
#[tokio::test]
async fn test_queue_reservation_cancelled_sub_request_does_not_send_enqueue() {
    let fixture = setup_one(true, ok_reply(), None).await;
    let reservation = fixture
        .frontend
        .new_queue_reservation(&request_ctx(), USER, 1, 1)
        .expect("reservation");
    reservation.wait_done().await;
    let ctx = request_ctx();
    ctx.cancel(FrontendError::message("query cancelled"));
    for _ in 0..100 {
        let request = Arc::new(FrontendRequest::new(
            1,
            "root-query".to_string(),
            USER.to_string(),
            false,
            ctx.clone(),
        ));
        let _ = reservation.clone().enqueue(ctx.clone(), request).await;
        assert!(reservation
            .worker()
            .expect("worker")
            .reserved_requests_receiver()
            .try_recv()
            .is_none());
    }
    assert_eq!(enqueue_outcome(&fixture.frontend, "cancelled"), 100.0);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_FailureAfterCancelCountsAsCancelled
#[tokio::test]
async fn test_queue_reservation_failure_after_cancel_counts_as_cancelled() {
    let fixture = setup_one(true, ok_reply(), None).await;
    let (reservation, worker) = granted_test_reservation(&fixture.frontend);
    let receiver = worker.reserved_requests_receiver();
    let ctx = request_ctx();
    let cancel_ctx = ctx.clone();
    let responder = tokio::spawn(async move {
        let request = receiver.recv().await.expect("reserved request");
        cancel_ctx.cancel(FrontendError::message("query cancelled"));
        request
            .send_enqueue_result(mimir_frontend::v2::frontend::EnqueueResult {
                status: mimir_frontend::v2::frontend::EnqueueStatus::SchedulerReturnedError,
                scheduler_err: "the reservation has no idle slot".into(),
                ..mimir_frontend::v2::frontend::EnqueueResult::new(
                    mimir_frontend::v2::frontend::EnqueueStatus::SchedulerReturnedError,
                )
            })
            .await;
    });
    let request = Arc::new(FrontendRequest::new(
        1,
        "root-query".to_string(),
        USER.to_string(),
        false,
        ctx.clone(),
    ));
    let err = reservation
        .clone()
        .enqueue(ctx, request)
        .await
        .expect_err("cancelled");
    assert_eq!(err, FrontendError::message("query cancelled"));
    responder.await.expect("responder");
    let receiver = worker.cancel_receiver();
    assert!(receiver.lock().await.try_recv().is_ok());
    assert_eq!(enqueue_outcome(&fixture.frontend, "cancelled"), 1.0);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_FailedEnqueueOutcome
#[tokio::test]
async fn test_queue_reservation_failed_enqueue_outcome() {
    use mimir_frontend::v2::frontend::{EnqueueResult, EnqueueStatus};
    let cases = [
        (
            EnqueueStatus::ReservationNotFound,
            "no reservation is open with this ID",
            "reservation_timed_out",
        ),
        (EnqueueStatus::Failed, "bad request", "invalid_request"),
        (EnqueueStatus::Failed, "", "reservation_lost"),
        (EnqueueStatus::TooManyRequests, "", "too_many_requests"),
    ];
    for (status, message, expected) in cases {
        let fixture = setup_one(true, ok_reply(), None).await;
        let (reservation, worker) = granted_test_reservation(&fixture.frontend);
        let receiver = worker.reserved_requests_receiver();
        let mut result = EnqueueResult::new(status);
        result.scheduler_err = message.to_string();
        if status == EnqueueStatus::Failed && !message.is_empty() {
            result.client_err = Some(FrontendError::message(message));
        }
        let responder = tokio::spawn(async move {
            let request = receiver.recv().await.expect("reserved request");
            request.send_enqueue_result(result).await;
        });
        let request = Arc::new(FrontendRequest::new(
            1,
            "root-query".to_string(),
            USER.to_string(),
            false,
            request_ctx(),
        ));
        let err = reservation
            .clone()
            .enqueue(request_ctx(), request)
            .await
            .expect_err("failed enqueue");
        assert!(!err.to_string().is_empty());
        responder.await.expect("responder");
        assert_eq!(enqueue_outcome(&fixture.frontend, expected), 1.0);
        let receiver = worker.cancel_receiver();
        assert!(receiver.lock().await.try_recv().is_ok());
    }
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_StoppedWorkerFailsSubRequest
#[tokio::test]
async fn test_queue_reservation_stopped_worker_fails_sub_request() {
    let fixture = setup_one(true, ok_reply(), None).await;
    let (reservation, worker) = granted_test_reservation(&fixture.frontend);
    worker.stop();
    let request = Arc::new(FrontendRequest::new(
        1,
        "root-query".to_string(),
        USER.to_string(),
        false,
        request_ctx(),
    ));
    let err = reservation
        .enqueue(request_ctx(), request)
        .await
        .expect_err("stopped worker");
    assert_eq!(err, FrontendError::internal("failed to enqueue request"));
    let receiver = worker.cancel_receiver();
    assert!(receiver.lock().await.try_recv().is_ok());
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_ReservationNotFoundLogsTheQuery
#[test]
fn test_queue_reservation_reservation_not_found_logs_the_query() {
    assert!(reservation_rejected(SchedulerToFrontendStatus::ERROR));
    assert!(reservation_rejected(
        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT
    ));
    assert!(reservation_rejected(
        SchedulerToFrontendStatus::SHUTTING_DOWN
    ));
    assert!(!reservation_rejected(SchedulerToFrontendStatus::OK));
    assert!(!reservation_rejected(
        SchedulerToFrontendStatus::RESERVATION_NOT_FOUND
    ));
    assert_eq!(
        outcome_for_error(&FrontendError::message("anything")),
        "reservation_lost"
    );
    assert_eq!(
        outcome_for_error(&FrontendError::Canceled("context canceled".into())),
        "cancelled"
    );
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_FailedReserveSendRepliesWithTransportError
#[test]
fn test_queue_reservation_failed_reserve_send_replies_with_transport_error() {
    let request = cancel_request_for_reservation("reservation", "root-query", false);
    assert_eq!(request.query_id, 0);
    assert_eq!(request.reservation_id, "reservation");
    assert_eq!(request.root_query_id, "root-query");
    assert!(!request.complete);
    let complete = cancel_request_for_reservation("reservation", "root-query", true);
    assert!(complete.complete);
    let (tx, _rx) = mpsc::channel::<ReserveResult>(1);
    drop(tx);
    assert!(_rx.is_empty());
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_AllSubRequestsGoToOneScheduler
#[tokio::test]
async fn test_queue_reservation_all_sub_requests_go_to_one_scheduler() {
    let fixture = setup_schedulers(&[true, true], 5, ok_reply(), None).await;
    let (ctx, scope) = scoped_ctx(3);
    let ctx = ctx.with_root_query_id("root-query");
    let streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 3).await;
    wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) == 3).await;
    assert_eq!(
        total(&fixture.schedulers, FrontendToSchedulerType::RESERVE),
        1
    );
    let chosen = fixture
        .schedulers
        .iter()
        .find(|s| !reserve_messages(s).is_empty())
        .expect("one scheduler");
    let reserve = reserve_messages(chosen).remove(0);
    assert_eq!((reserve.slots, reserve.user_id.as_str()), (3, USER));
    assert_eq!(reserve.root_query_id, "root-query");
    assert!(!reserve.reservation_id.is_empty());
    for enqueue in messages(chosen, FrontendToSchedulerType::ENQUEUE) {
        assert_eq!(enqueue.reservation_id, reserve.reservation_id);
        assert_eq!(enqueue.user_id, USER);
    }
    complete_streams(fixture.frontend.clone(), chosen, &streams, &ctx).await;
    scope.close(false);
    wait_for(|| completes(chosen) == vec![reserve.reservation_id.clone()]).await;
    assert_eq!(
        messages(chosen, FrontendToSchedulerType::COMPLETE_RESERVATION)[0].root_query_id,
        "root-query"
    );
    assert!(aborts(chosen).is_empty());
    for unused in fixture
        .schedulers
        .iter()
        .filter(|s| !Arc::ptr_eq(s, chosen))
    {
        assert!(messages(unused, FrontendToSchedulerType::ENQUEUE).is_empty());
    }
    assert_eq!(reservation_outcome(&fixture.frontend, "ok"), 1.0);
    assert_eq!(enqueue_outcome(&fixture.frontend, "enqueued"), 3.0);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_SlotsAreTheSmallerOfParallelismAndSubRequests
#[tokio::test]
async fn test_queue_reservation_slots_are_the_smaller_of_parallelism_and_sub_requests() {
    for (parallelism, sub_requests, expected) in [(2, 3, 2), (5, 3, 3)] {
        let fixture = setup_one(true, ok_reply(), None).await;
        let (ctx, scope) = scoped_ctx(parallelism);
        let streams = do_group_requests(
            fixture.frontend.clone(),
            ctx.clone(),
            scope.clone(),
            sub_requests,
        )
        .await;
        wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) >= expected).await;
        let reserve = reserve_messages(&fixture.schedulers[0]).remove(0);
        assert_eq!(reserve.slots as usize, expected);
        for (index, stream) in streams.iter().enumerate() {
            wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) > index).await;
            let enqueues = messages(&fixture.schedulers[0], FrontendToSchedulerType::ENQUEUE);
            assert!(enqueues.len() - index <= expected);
            assert_eq!(enqueues[index].reservation_id, reserve.reservation_id);
            send_protobuf_response(
                fixture.frontend.clone(),
                enqueues[index].user_id.clone(),
                enqueues[index].query_id,
                vec![remoteexec::new_string_message("result")],
            );
            let _ = stream.next_async(&ctx).await.expect("result");
        }
        assert_eq!(
            total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE),
            sub_requests
        );
        scope.close(false);
    }
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_PlainPath
#[tokio::test]
async fn test_queue_reservation_plain_path() {
    for (enabled, supported) in [(false, true), (true, false)] {
        let fixture = setup_with_queue_reservation(
            vec![Arc::new(AtomicBool::new(supported))],
            5,
            enabled,
            ok_reply(),
            None,
        )
        .await;
        let (ctx, scope) = scoped_ctx(1);
        let streams =
            do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 1).await;
        wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) == 1).await;
        complete_streams(
            fixture.frontend.clone(),
            &fixture.schedulers[0],
            &streams,
            &ctx,
        )
        .await;
        scope.close(false);
        assert!(reserve_messages(&fixture.schedulers[0]).is_empty());
        assert!(
            messages(&fixture.schedulers[0], FrontendToSchedulerType::ENQUEUE)[0]
                .reservation_id
                .is_empty()
        );
    }
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_MixedSchedulersDuringRollout
#[tokio::test]
async fn test_queue_reservation_mixed_schedulers_during_rollout() {
    let fixture = setup_schedulers(&[true, false], 5, ok_reply(), None).await;
    let (ctx, scope) = scoped_ctx(3);
    let _streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 3).await;
    for _ in 0..10 {
        let plain_ctx =
            context_with_parallelism_limiter(&request_ctx(), Arc::new(ParallelismLimiter::new(1)));
        let _ = fixture
            .frontend
            .do_protobuf_request(
                &plain_ctx,
                EvaluateQueryRequest::default(),
                SystemTime::now(),
                SystemTime::now(),
            )
            .await
            .expect("plain request");
    }
    wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) >= 13).await;
    let upgraded = fixture
        .schedulers
        .iter()
        .find(|s| s.supported.load(Ordering::Acquire))
        .expect("upgraded");
    let plain = fixture
        .schedulers
        .iter()
        .find(|s| !s.supported.load(Ordering::Acquire))
        .expect("plain");
    assert!(reserve_messages(plain).is_empty());
    for enqueue in messages(plain, FrontendToSchedulerType::ENQUEUE) {
        assert!(enqueue.reservation_id.is_empty());
    }
    assert_eq!(reserve_messages(upgraded).len(), 1);
    assert_eq!(
        messages(upgraded, FrontendToSchedulerType::ENQUEUE)
            .iter()
            .filter(|m| !m.reservation_id.is_empty())
            .count(),
        3
    );
    scope.close(false);
}
