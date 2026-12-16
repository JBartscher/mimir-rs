#![allow(clippy::unwrap_used)]
#![allow(dead_code, unused_imports)]

include!("common/v2_queue_reservation_helpers.rs");

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_SchedulerUpgradedWhileFrontendRuns
#[tokio::test]
async fn test_queue_reservation_scheduler_upgraded_while_frontend_runs() {
    let supported = Arc::new(AtomicBool::new(false));
    let upgrade = Arc::new(AtomicBool::new(true));
    let reply_supported = supported.clone();
    let reply_upgrade = upgrade.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |msg| {
        if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32
            && reply_upgrade.swap(false, Ordering::SeqCst)
        {
            reply_supported.store(true, Ordering::SeqCst);
            return SchedulerToFrontend {
                status: SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
                ..Default::default()
            };
        }
        ok()
    });
    let fixture = setup_with_supported_flags(vec![supported.clone()], 1, reply, None).await;
    let plain_ctx = request_ctx();
    let trigger = fixture
        .frontend
        .do_protobuf_request(
            &plain_ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("trigger request");
    wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) == 1).await;
    drop(trigger);
    wait_for(|| fixture.scheduler_workers_reservation_streams_count() > 0).await;
    let (ctx, scope) = scoped_ctx(2);
    let _streams = do_group_requests(fixture.frontend.clone(), ctx, scope.clone(), 2).await;
    wait_for(|| {
        messages(&fixture.schedulers[0], FrontendToSchedulerType::ENQUEUE)
            .iter()
            .filter(|message| !message.reservation_id.is_empty())
            .count()
            == 2
    })
    .await;
    assert_eq!(reserve_messages(&fixture.schedulers[0])[0].slots, 2);
    scope.close(false);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_BrokenStreamAbortsLostReservation
#[tokio::test]
async fn test_queue_reservation_broken_stream_aborts_lost_reservation() {
    let fixture = setup_schedulers(&[true, true], 2, ok_reply(), None).await;
    for scheduler in &fixture.schedulers {
        scheduler.close_on_reserve.store(true, Ordering::SeqCst);
    }
    let (ctx, scope) = scoped_ctx(1);
    let streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 1).await;
    let err = streams[0]
        .next_async(&ctx)
        .await
        .expect_err("all reserves lost");
    assert!(err.to_string().contains("failed to enqueue request"));
    wait_for(|| {
        fixture
            .schedulers
            .iter()
            .map(|scheduler| reserve_messages(scheduler).len())
            .sum::<usize>()
            >= 3
    })
    .await;
    let reserves: Vec<_> = fixture
        .schedulers
        .iter()
        .flat_map(|scheduler| reserve_messages(scheduler))
        .collect();
    let mut ids: Vec<_> = reserves
        .iter()
        .map(|message| message.reservation_id.clone())
        .collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), reserves.len());
    wait_for(|| {
        let mut aborted: Vec<_> = fixture
            .schedulers
            .iter()
            .flat_map(|scheduler| aborts(scheduler))
            .collect();
        aborted.sort();
        aborted == ids
    })
    .await;
    assert_eq!(
        total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE),
        0
    );
    scope.close(false);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_RetriesReserve
#[tokio::test]
async fn test_queue_reservation_retries_reserve() {
    let first = Arc::new(AtomicBool::new(true));
    let first_reply = first.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |msg| {
        if msg.r#type == FrontendToSchedulerType::RESERVE as i32
            && first_reply.swap(false, Ordering::SeqCst)
        {
            return status(SchedulerToFrontendStatus::SHUTTING_DOWN);
        }
        ok()
    });
    let fixture = setup_one(true, reply, None).await;
    let (ctx, scope) = scoped_ctx(1);
    let _streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 1).await;
    wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) == 1).await;
    let attempts = reserve_messages(&fixture.schedulers[0]);
    assert_eq!(attempts.len(), 2);
    assert_ne!(attempts[0].reservation_id, attempts[1].reservation_id);
    assert_eq!(
        messages(&fixture.schedulers[0], FrontendToSchedulerType::ENQUEUE)[0].reservation_id,
        attempts[1].reservation_id
    );
    assert!(aborts(&fixture.schedulers[0]).is_empty());
    assert_eq!(reservation_outcome(&fixture.frontend, "shutting_down"), 1.0);
    assert_eq!(reservation_outcome(&fixture.frontend, "ok"), 1.0);
    assert_eq!(enqueue_outcome(&fixture.frontend, "enqueued"), 1.0);
    scope.close(false);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_TooManyRequestsIsFinal
#[tokio::test]
async fn test_queue_reservation_too_many_requests_is_final() {
    let fixture = setup_schedulers(
        &[true, true],
        5,
        Arc::new(|_| status(SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT)),
        None,
    )
    .await;
    let (ctx, scope) = scoped_ctx(1);
    let streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 2).await;
    for stream in streams {
        let err = stream
            .next_async(&ctx)
            .await
            .expect_err("too many requests");
        assert_eq!(
            err,
            FrontendError::too_many_requests("too many outstanding requests")
        );
    }
    assert_eq!(enqueue_outcome(&fixture.frontend, "too_many_requests"), 2.0);
    assert_eq!(
        total(&fixture.schedulers, FrontendToSchedulerType::RESERVE),
        1
    );
    assert_eq!(
        total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE),
        0
    );
    scope.close(false);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_ErrorUsesPlainPath
#[tokio::test]
async fn test_queue_reservation_error_uses_plain_path() {
    let fixture = setup_one(
        true,
        Arc::new(|msg| {
            if msg.r#type == FrontendToSchedulerType::RESERVE as i32 {
                return SchedulerToFrontend {
                    status: SchedulerToFrontendStatus::ERROR as i32,
                    error: "the reservation requests more slots than the per-tenant queue cap"
                        .into(),
                    ..Default::default()
                };
            }
            ok()
        }),
        None,
    )
    .await;
    let (ctx, scope) = scoped_ctx(2);
    let streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 2).await;
    wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) == 2).await;
    for enqueue in messages(&fixture.schedulers[0], FrontendToSchedulerType::ENQUEUE) {
        assert!(enqueue.reservation_id.is_empty());
    }
    complete_streams(
        fixture.frontend.clone(),
        &fixture.schedulers[0],
        &streams,
        &ctx,
    )
    .await;
    scope.close(false);
    assert_eq!(reserve_messages(&fixture.schedulers[0]).len(), 1);
    assert!(completes(&fixture.schedulers[0]).is_empty());
    assert!(aborts(&fixture.schedulers[0]).is_empty());
    assert_eq!(enqueue_outcome(&fixture.frontend, "enqueued"), 2.0);
    assert_eq!(
        reservation_outcome(&fixture.frontend, "scheduler_error"),
        1.0
    );
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_FailedSubRequestAbortsReservation
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_queue_reservation_failed_sub_request_aborts_reservation() {
    let enqueues = Arc::new(AtomicUsize::new(0));
    let enqueues_reply = enqueues.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |msg| {
        if msg.r#type != FrontendToSchedulerType::ENQUEUE as i32 {
            return ok();
        }
        if enqueues_reply.fetch_add(1, Ordering::SeqCst) >= 1 {
            return SchedulerToFrontend {
                status: SchedulerToFrontendStatus::ERROR as i32,
                error: "enqueue failed".into(),
                ..Default::default()
            };
        }
        ok()
    });
    let fixture = setup_one(true, reply, None).await;
    let (ctx, scope) = scoped_ctx(1);
    let ctx = ctx.with_root_query_id("root-query");
    let streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 2).await;
    let mut errors = Vec::new();
    for (index, stream) in streams.iter().enumerate() {
        if index == 0 {
            wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE) == 1).await;
            let enqueue =
                messages(&fixture.schedulers[0], FrontendToSchedulerType::ENQUEUE)[0].clone();
            send_protobuf_response(
                fixture.frontend.clone(),
                enqueue.user_id,
                enqueue.query_id,
                vec![remoteexec::new_string_message("result")],
            );
        }
        if let Err(err) = stream.next_async(&ctx).await {
            errors.push(err);
        }
    }
    assert_eq!(errors, vec![FrontendError::internal("enqueue failed")]);
    assert_eq!(enqueue_outcome(&fixture.frontend, "enqueued"), 1.0);
    assert_eq!(enqueue_outcome(&fixture.frontend, "scheduler_error"), 1.0);
    let reserve = reserve_messages(&fixture.schedulers[0]).remove(0);
    wait_for(|| aborts(&fixture.schedulers[0]) == vec![reserve.reservation_id.clone()]).await;
    for cancel in aborts(&fixture.schedulers[0]) {
        let msg = messages(&fixture.schedulers[0], FrontendToSchedulerType::CANCEL)
            .into_iter()
            .find(|message| message.reservation_id == cancel)
            .expect("cancel message");
        assert_eq!(msg.root_query_id, "root-query");
    }
    scope.close(false);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_ReservationNotFoundCountsAsTimedOut
#[tokio::test]
async fn test_queue_reservation_reservation_not_found_counts_as_timed_out() {
    let reply: Arc<ReplyFn> = Arc::new(|msg| {
        if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
            return SchedulerToFrontend {
                status: SchedulerToFrontendStatus::RESERVATION_NOT_FOUND as i32,
                error: "no reservation is open with this ID".into(),
                ..Default::default()
            };
        }
        ok()
    });
    let fixture = setup_one(true, reply, None).await;
    let (ctx, scope) = scoped_ctx(1);
    let streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 1).await;
    let err = streams[0]
        .next_async(&ctx)
        .await
        .expect_err("reservation missing");
    assert_eq!(
        err,
        FrontendError::internal("no reservation is open with this ID")
    );
    assert_eq!(
        enqueue_outcome(&fixture.frontend, "reservation_timed_out"),
        1.0
    );
    scope.close(false);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_BusySchedulerDoesNotTakeReservation
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_queue_reservation_busy_scheduler_does_not_take_reservation() {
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
    let fixture = setup_schedulers(&[true, true], 1, reply, None).await;
    for i in 1..=2 {
        let (ctx, scope) = scoped_ctx(1);
        let _streams = do_group_requests(fixture.frontend.clone(), ctx, scope.clone(), 1).await;
        wait_for(|| total(&fixture.schedulers, FrontendToSchedulerType::RESERVE) == i).await;
    }
    release.add_permits(2);
    assert_eq!(
        fixture
            .schedulers
            .iter()
            .filter(|scheduler| !reserve_messages(scheduler).is_empty())
            .count(),
        2
    );
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_ReserveStopsWhenTheQueryContextEnds
#[tokio::test]
async fn test_queue_reservation_reserve_stops_when_the_query_context_ends() {
    let fixture = setup_one(false, ok_reply(), None).await;
    let reservation = Arc::new(QueueReservation::new(
        fixture.frontend.clone(),
        USER.to_string(),
        "root-query".to_string(),
        1,
        mimir_frontend::v2::frontend::SharedQueue::new().receiver(),
    ));
    let ctx = request_ctx();
    ctx.cancel(FrontendError::message("query cancelled"));
    reservation.run(ctx).await;
    assert_eq!(
        reservation.error(),
        Some(FrontendError::message("query cancelled"))
    );
    assert!(reservation.worker().is_none());
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_UsesPlainPathWhenNoStreamSupportsQueueReservation
#[test]
fn test_queue_reservation_uses_plain_path_when_no_stream_supports_queue_reservation() {
    let frontend = Frontend::new(
        Config {
            queue_reservation_enabled: true,
            ..Config::default()
        },
        Arc::new(limits),
        None,
    )
    .expect("frontend");
    assert!(frontend
        .new_queue_reservation(&RequestContext::background(), USER, 1, 1)
        .is_none());
    assert!(frontend
        .scheduler_workers()
        .reservation_streams()
        .gone()
        .is_closed());
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_NoSlotsUsesPlainPath
#[test]
fn test_queue_reservation_no_slots_uses_plain_path() {
    let frontend = Frontend::new(Config::default(), Arc::new(limits), None).expect("frontend");
    assert!(frontend
        .new_queue_reservation(&RequestContext::background(), USER, 3, 0)
        .is_none());
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_LostReservationStreamsFailSubRequests
#[tokio::test]
async fn test_queue_reservation_lost_reservation_streams_fail_sub_requests() {
    let reply_state = Arc::new(AtomicBool::new(true));
    let state_for_reply = reply_state.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |msg| {
        if msg.r#type != FrontendToSchedulerType::ENQUEUE as i32 {
            return ok();
        }
        state_for_reply.store(false, Ordering::SeqCst);
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
            ..Default::default()
        }
    });
    let supported = vec![reply_state];
    let fixture = setup_with_supported_flags(supported, 1, reply, None).await;
    let (ctx, scope) = scoped_ctx(1);
    let streams = do_group_requests(fixture.frontend.clone(), ctx.clone(), scope.clone(), 2).await;
    for stream in streams {
        assert!(stream.next_async(&ctx).await.is_err());
    }
    assert_eq!(
        total(&fixture.schedulers, FrontendToSchedulerType::ENQUEUE),
        1
    );
    assert_eq!(enqueue_outcome(&fixture.frontend, "reservation_lost"), 2.0);
    scope.close(false);
}

// Upstream: pkg/frontend/v2/queue_reservation_test.go::TestQueueReservation_CloseIsDroppedWhenCancelChannelIsFull
#[tokio::test]
async fn test_queue_reservation_close_is_dropped_when_cancel_channel_is_full() {
    let fixture = setup_one(true, ok_reply(), None).await;
    let reservation = fixture
        .frontend
        .new_queue_reservation(&request_ctx(), USER, 1, 1)
        .expect("reservation");
    reservation.wait_done().await;
    let worker = test_worker();
    for query_id in 0..mimir_frontend::v2::frontend::SCHEDULER_WORKER_CANCEL_CHAN_CAPACITY {
        worker
            .cancel_sender()
            .try_send(mimir_frontend::v2::frontend::CancelRequest {
                query_id: query_id as u64 + 1,
                ..Default::default()
            })
            .expect("fill cancel channel");
    }
    reservation.close(true);
    let receiver = worker.cancel_receiver();
    let mut receiver = receiver.lock().await;
    for _ in 0..mimir_frontend::v2::frontend::SCHEDULER_WORKER_CANCEL_CHAN_CAPACITY {
        assert!(receiver.try_recv().is_ok());
    }
    assert!(receiver.try_recv().is_err());
}
