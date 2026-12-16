#![allow(non_snake_case, dead_code, unused_imports, clippy::await_holding_lock)]

//! Upstream scheduler queue-reservation tests.

mod support;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_common::queue::{Reservation, ReservationOutcome};
use mimir_proto::schedulerpb::SchedulerToFrontend;
use mimir_proto::schedulerpb::{FrontendToScheduler, SchedulerToFrontendStatus};
use mimir_scheduler::scheduler::{Config, Scheduler};
use support::*;

async fn reserve(fl: &mut FrontendLoop, id: &str, user: &str, slots: usize) {
    let response = send_frontend_message(fl, reserve_message(id, user, slots)).await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
}

async fn reserved(fl: &mut FrontendLoop, id: &str, user: &str, query_id: u64) {
    let response = send_frontend_message(fl, reserved_enqueue(id, user, query_id)).await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
}

async fn complete(fl: &mut FrontendLoop, id: &str) {
    let response = send_frontend_message(fl, complete_message(id)).await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
}

async fn abort(fl: &mut FrontendLoop, id: &str) {
    let response = send_frontend_message(fl, abort_message(id)).await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
}

fn idle_slots(registry: &prometheus::Registry) -> Vec<(String, usize)> {
    metric_family(registry, "cortex_query_scheduler_reservation_idle_slots")
        .map(|family| {
            family
                .get_metric()
                .iter()
                .map(|metric| {
                    let user = metric
                        .get_label()
                        .iter()
                        .find(|label| label.get_name() == "user")
                        .map(|label| label.get_value().to_string())
                        .unwrap_or_default();
                    (user, metric.get_gauge().get_value() as usize)
                })
                .collect()
        })
        .unwrap_or_default()
}

fn closed_count(registry: &prometheus::Registry, outcome: &str) -> f64 {
    metric_value(
        registry,
        "cortex_query_scheduler_reservations_closed_total",
        &[("user", "test"), ("outcome", outcome)],
    )
}

fn rejected_count(registry: &prometheus::Registry, reason: &str) -> f64 {
    metric_value(
        registry,
        "cortex_query_scheduler_reservations_rejected_total",
        &[("user", "test"), ("reason", reason)],
    )
}

async fn receive_query(querier: &mut QuerierLoop) -> u64 {
    recv_query_id(querier).await
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_SlotsAreReusedAcrossAllSubRequests
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_SlotsAreReusedAcrossAllSubRequests() {
    const SLOTS: usize = 4;
    const TOTAL: u64 = 64;
    let test = setup_reservation_scheduler(|cfg| {
        cfg.max_outstanding_per_tenant = SLOTS;
    })
    .await;
    let reg = test.registry.as_ref().unwrap();
    let (mut fl, init) = init_frontend_loop(&test, "frontend-1").await;
    assert!(init.queue_reservation_supported);
    reserve(&mut fl, "reservation-1", "test", SLOTS).await;
    for id in 1..=SLOTS as u64 {
        reserved(&mut fl, "reservation-1", "test", id).await;
    }
    let mut querier = init_querier_loop(&test, "querier-1").await;
    for id in (SLOTS as u64 + 1)..=TOTAL {
        assert_eq!(id - SLOTS as u64, receive_query(&mut querier).await);
        finish_query(&mut querier).await;
        reserved(&mut fl, "reservation-1", "test", id).await;
    }
    for id in (TOTAL - SLOTS as u64 + 1)..=TOTAL {
        assert_eq!(id, receive_query(&mut querier).await);
        finish_query(&mut querier).await;
    }
    assert!(!metric_exists(
        reg,
        "cortex_query_scheduler_reservations_closed_total",
        &[("user", "test")]
    ));
    complete(&mut fl, "reservation-1").await;
    assert_eq!(1.0, closed_count(reg, "completed"));
    assert!(idle_slots(reg).is_empty());
    let late = send_frontend_message(
        &mut fl,
        reserved_enqueue("reservation-1", "test", TOTAL + 1),
    )
    .await;
    assert_eq!(
        SchedulerToFrontendStatus::RESERVATION_NOT_FOUND as i32,
        late.status
    );
    assert_eq!("no reservation is open with this ID", late.error);
    complete(&mut fl, "reservation-1").await;
    assert_eq!(1.0, closed_count(reg, "completed"));
    assert_eq!(
        0,
        metric_count(reg, "cortex_query_scheduler_discarded_requests_total")
    );
    assert_eq!(
        1,
        histogram_sample_count(reg, "cortex_query_scheduler_reservation_slots")
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_UnusableReservation
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_UnusableReservation() {
    let logs = Arc::new(LogBuffer::default());
    let test = setup_reservation_scheduler_with_logger(logs.clone(), |_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    let (mut other, _) = init_frontend_loop(&test, "frontend-2").await;
    reserve(&mut fl, "reservation-1", "test", 1).await;

    let mut first = reserved_enqueue("reservation-1", "test", 1);
    first.root_query_id = "root-1".to_string();
    let response = send_frontend_message(&mut fl, first).await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
    assert_eq!("root-1", pending_request(&test.scheduler, 1).root_query_id);
    {
        let spans = test.spans.lock();
        let enqueue: Vec<_> = spans.iter().filter(|s| s.name == "enqueue").collect();
        assert_eq!(enqueue.len(), 1);
        assert!(enqueue[0]
            .attributes
            .iter()
            .any(|a| a.key == mimir_common::rootqueryid::FIELD_NAME
                && a.value == mimir_common::tracing::SpanAttrValue::String("root-1".into())));
    }

    for (name, other_frontend, message, status, error) in [
        (
            "no idle slot",
            false,
            reserved_enqueue("reservation-1", "test", 2),
            SchedulerToFrontendStatus::ERROR,
            "the reservation has no idle slot",
        ),
        (
            "unknown reservation",
            false,
            reserved_enqueue("reservation-unknown", "test", 3),
            SchedulerToFrontendStatus::RESERVATION_NOT_FOUND,
            "no reservation is open with this ID",
        ),
        (
            "other tenant",
            false,
            reserved_enqueue("reservation-1", "other", 4),
            SchedulerToFrontendStatus::ERROR,
            "the reservation belongs to another tenant",
        ),
        (
            "other frontend",
            true,
            reserved_enqueue("reservation-1", "test", 5),
            SchedulerToFrontendStatus::RESERVATION_NOT_FOUND,
            "no reservation is open with this ID",
        ),
    ] {
        let response = if other_frontend {
            send_frontend_message(&mut other, message).await
        } else {
            send_frontend_message(&mut fl, message).await
        };
        assert_eq!(status as i32, response.status, "{name}");
        assert_eq!(error, response.error, "{name}");
    }
    let logs = logs.contents();
    assert_eq!(
        2,
        logs.matches("rejected a sub-request that breaks the reservation contract")
            .count()
    );
    for id in [2, 3, 4] {
        assert!(!is_pending(&test.scheduler, id), "query {id}");
    }
    assert!(is_pending(&test.scheduler, 1));
    assert_eq!(
        0,
        metric_count(reg, "cortex_query_scheduler_discarded_requests_total")
    );
    assert_eq!(
        0,
        metric_count(reg, "cortex_query_scheduler_reservations_closed_total")
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_FrontendDisconnect
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_FrontendDisconnect() {
    let test = setup_reservation_scheduler(|_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    let (mut leaving, _) = init_frontend_loop(&test, "frontend-1").await;
    let (mut staying, _) = init_frontend_loop(&test, "frontend-2").await;
    reserve(&mut leaving, "reservation-1", "test", 2).await;
    reserve(&mut leaving, "reservation-2", "test", 1).await;
    reserve(&mut leaving, "reservation-3", "other", 2).await;
    reserved(&mut leaving, "reservation-1", "test", 10).await;
    let inserted = pending_request(&test.scheduler, 10);
    assert!(inserted.ctx.err().is_none());
    reserve(&mut staying, "reservation-1", "test", 1).await;
    assert_eq!(vec![("other".to_string(), 2), ("test".to_string(), 3)], {
        let mut slots = idle_slots(reg);
        slots.sort();
        slots
    });
    leaving.close_and_exhaust().await;
    wait_until(Duration::from_secs(5), || {
        metric_value(
            reg,
            "cortex_query_scheduler_reservations_closed_total",
            &[("user", "test"), ("outcome", "frontend_disconnected")],
        ) == 2.0
            && metric_value(
                reg,
                "cortex_query_scheduler_reservations_closed_total",
                &[("user", "other"), ("outcome", "frontend_disconnected")],
            ) == 1.0
    })
    .await;
    assert_eq!(vec![("test".to_string(), 1)], idle_slots(reg));
    assert_eq!(1.0, test.scheduler.get_connected_frontend_clients_metric());
    assert!(inserted.ctx.is_cancelled());
    assert_eq!(
        "frontend_disconnected",
        match inserted.ctx.cause().unwrap() {
            mimir_scheduler::scheduler_request::CancelCause::FrontendDisconnected =>
                "frontend_disconnected",
            _ => "other",
        }
    );
    reserve(
        &mut staying,
        "reservation-2",
        "test",
        TEST_MAX_OUTSTANDING_PER_TENANT - 2,
    )
    .await;
    reserve(
        &mut staying,
        "reservation-3",
        "other",
        TEST_MAX_OUTSTANDING_PER_TENANT,
    )
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_NewStreamAfterTheLastStreamEndsSeesTheReleasedSlots
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_NewStreamAfterTheLastStreamEndsSeesTheReleasedSlots() {
    let test = setup_reservation_scheduler(|_| {}).await;
    let (mut first, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(
        &mut first,
        "reservation-1",
        "test",
        TEST_MAX_OUTSTANDING_PER_TENANT,
    )
    .await;
    first.close_and_exhaust().await;
    wait_until(Duration::from_secs(5), || {
        test.scheduler.get_connected_frontend_clients_metric() == 0.0
    })
    .await;
    let (mut second, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(
        &mut second,
        "reservation-2",
        "test",
        TEST_MAX_OUTSTANDING_PER_TENANT,
    )
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_StreamCloseKeepsTheReservationWhileTheFrontendHasAnotherStream
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_StreamCloseKeepsTheReservationWhileTheFrontendHasAnotherStream(
) {
    let test = setup_reservation_scheduler(|_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    let (mut opener, _) = init_frontend_loop(&test, "frontend-1").await;
    let (mut other, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut opener, "reservation-1", "test", 2).await;
    reserved(&mut opener, "reservation-1", "test", 10).await;
    let inserted = pending_request(&test.scheduler, 10);
    opener.close_and_exhaust().await;
    wait_until(Duration::from_secs(5), || {
        test.scheduler.get_connected_frontend_clients_metric() == 1.0
    })
    .await;
    assert_eq!(vec![("test".to_string(), 1)], idle_slots(reg));
    assert!(inserted.ctx.err().is_none());
    reserved(&mut other, "reservation-1", "test", 11).await;
    assert!(idle_slots(reg).is_empty());
    complete(&mut other, "reservation-1").await;
    assert_eq!(1.0, closed_count(reg, "completed"));
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_AbortReleasesTheIdleSlotsAndKeepsTheQueuedSubRequests
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_AbortReleasesTheIdleSlotsAndKeepsTheQueuedSubRequests() {
    let test = setup_reservation_scheduler(|_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut fl, "reservation-1", "test", 3).await;
    reserved(&mut fl, "reservation-1", "test", 10).await;
    let inserted = pending_request(&test.scheduler, 10);
    abort(&mut fl, "reservation-1").await;
    assert_eq!(1.0, closed_count(reg, "aborted"));
    assert!(idle_slots(reg).is_empty());
    assert!(inserted.ctx.err().is_none());
    assert!(is_pending(&test.scheduler, 10));
    reserve(
        &mut fl,
        "reservation-2",
        "test",
        TEST_MAX_OUTSTANDING_PER_TENANT - 1,
    )
    .await;
    abort(&mut fl, "reservation-1").await;
    assert_eq!(1.0, closed_count(reg, "aborted"));
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_ReaperClosesOnlyAnIdleReservation
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_ReaperClosesOnlyAnIdleReservation() {
    let test = setup_reservation_scheduler(|cfg| {
        cfg.queue_reservation_timeout = Duration::from_secs(3600);
    })
    .await;
    let reg = test.registry.as_ref().unwrap();
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut fl, "reservation-1", "test", 2).await;
    reserved(&mut fl, "reservation-1", "test", 10).await;
    test.scheduler
        .reap_reservations_at(SystemTime::now() + Duration::from_secs(2 * 3600))
        .await;
    assert_eq!(0.0, closed_count(reg, "timed_out"));
    assert_eq!(vec![("test".to_string(), 1)], idle_slots(reg));

    let mut querier = init_querier_loop(&test, "querier-1").await;
    assert_eq!(10, receive_query(&mut querier).await);
    test.scheduler
        .reap_reservations_at(SystemTime::now() + Duration::from_secs(4 * 3600))
        .await;
    assert_eq!(0.0, closed_count(reg, "timed_out"));
    assert_eq!(vec![("test".to_string(), 2)], idle_slots(reg));
    finish_query(&mut querier).await;

    let mut reap_at = SystemTime::now() + Duration::from_secs(2 * 3600);
    wait_until_async(Duration::from_secs(5), || {
        reap_at += Duration::from_secs(2 * 3600);
        let scheduler = test.scheduler.clone();
        async move {
            scheduler.reap_reservations_at(reap_at).await;
            closed_count(reg, "timed_out") == 1.0
        }
    })
    .await;
    assert!(idle_slots(reg).is_empty());
    reserve(
        &mut fl,
        "reservation-2",
        "test",
        TEST_MAX_OUTSTANDING_PER_TENANT,
    )
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_ReaperTimerClosesAnIdleReservation
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_ReaperTimerClosesAnIdleReservation() {
    let logs = Arc::new(LogBuffer::default());
    let test = setup_reservation_scheduler_with_logger(logs.clone(), |cfg| {
        cfg.queue_reservation_timeout = Duration::from_millis(50);
    })
    .await;
    let reg = test.registry.as_ref().unwrap();
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    let mut reserve = reserve_message("reservation-1", "test", 2);
    reserve.root_query_id = "root-1".to_string();
    let response = send_frontend_message(&mut fl, reserve).await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
    wait_until(Duration::from_secs(5), || {
        logs.contents().contains("reservation timed out, so the query-scheduler released its idle slots")
            && logs.contents().contains("tenant=test reservation_id=reservation-1 inserted=0 released=2 root_query_id=root-1")
    })
    .await;
    assert_eq!(1.0, closed_count(reg, "timed_out"));
    assert!(idle_slots(reg).is_empty());
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerRequest_FinishReservedSubRequestRunsOnce
#[test]
fn TestSchedulerRequest_FinishReservedSubRequestRunsOnce() {
    let req = mimir_scheduler::scheduler_request::SchedulerRequest {
        frontend_addr: "frontend".to_string(),
        user_id: "test".to_string(),
        query_id: 1,
        root_query_id: String::new(),
        http_request: None,
        protobuf_request: None,
        stats_enabled: false,
        additional_queue_dimensions: Vec::new(),
        enqueue_time: SystemTime::now(),
        dispatched: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ctx: mimir_scheduler::scheduler_request::RequestContext::new(),
        queue_span: Arc::new(parking_lot::Mutex::new(None)),
        parent_span_context: Default::default(),
        reservation: Arc::new(parking_lot::Mutex::new(Some(Arc::new(Reservation::new(
            mimir_common::queue::ReservationKey {
                owner: "frontend".to_string(),
                id: "reservation".to_string(),
            },
            "test".to_string(),
            String::new(),
            1,
            SystemTime::now(),
        ))))),
    };
    req.finish_reserved_sub_request();
    assert!(req.reservation().is_none());
    req.finish_reserved_sub_request();
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_QuerierLoopFinishesEachSubRequestOnce
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_QuerierLoopFinishesEachSubRequestOnce() {
    let test = setup_reservation_scheduler(|cfg| {
        cfg.queue_reservation_timeout = Duration::from_secs(3600);
    })
    .await;
    let reg = test.registry.as_ref().unwrap();
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut fl, "reservation-1", "test", 3).await;
    reserved(&mut fl, "reservation-1", "test", 1).await;
    reserved(&mut fl, "reservation-1", "test", 2).await;
    let response = send_frontend_message(
        &mut fl,
        FrontendToScheduler {
            r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::CANCEL as i32,
            query_id: 1,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
    let mut querier = init_querier_loop(&test, "querier-1").await;
    assert_eq!(2, receive_query(&mut querier).await);
    finish_query(&mut querier).await;
    reserved(&mut fl, "reservation-1", "test", 3).await;
    assert_eq!(3, receive_query(&mut querier).await);
    test.scheduler
        .reap_reservations_at(SystemTime::now() + Duration::from_secs(2 * 3600))
        .await;
    assert_eq!(0.0, closed_count(reg, "timed_out"));
    finish_query(&mut querier).await;
    let mut reap_at = SystemTime::now() + Duration::from_secs(2 * 3600);
    wait_until_async(Duration::from_secs(5), || {
        reap_at += Duration::from_secs(2 * 3600);
        let scheduler = test.scheduler.clone();
        async move {
            scheduler.reap_reservations_at(reap_at).await;
            closed_count(reg, "timed_out") == 1.0
        }
    })
    .await;
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_QuerierFailureFinishesTheSubRequest
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_QuerierFailureFinishesTheSubRequest() {
    for mode in ["close", "cancel"] {
        let test = setup_reservation_scheduler(|cfg| {
            cfg.queue_reservation_timeout = Duration::from_secs(3600);
        })
        .await;
        let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
        reserve(&mut fl, "reservation-1", "test", 1).await;
        reserved(&mut fl, "reservation-1", "test", 1).await;
        let mut querier = init_querier_loop(&test, "querier-1").await;
        let msg = querier.recv().await.unwrap();
        assert_eq!(1, msg.query_id);
        if mode == "close" {
            querier.close_and_exhaust().await;
        } else {
            let response = send_frontend_message(
                &mut fl,
                FrontendToScheduler {
                    r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::CANCEL as i32,
                    query_id: 1,
                    ..Default::default()
                },
            )
            .await;
            assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
        }
        let mut reap_at = SystemTime::now() + Duration::from_secs(2 * 3600);
        let reg = test.registry.as_ref().unwrap();
        wait_until_async(Duration::from_secs(5), || {
            reap_at += Duration::from_secs(2 * 3600);
            let scheduler = test.scheduler.clone();
            async move {
                scheduler.reap_reservations_at(reap_at).await;
                closed_count(reg, "timed_out") == 1.0
            }
        })
        .await;
    }
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_RejectsInvalidReserve
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_RejectsInvalidReserve() {
    let bad_tenant = "badÿ";
    let tenant_error = mimir_common::tenant::parse_tenant_ids(bad_tenant).unwrap_err();
    for (
        name,
        disabled,
        reserve_first,
        reservation_id,
        user,
        slots,
        expected_error,
        expected_reason,
    ) in [
        (
            "queue reservation disabled",
            true,
            false,
            "reservation-1",
            "test",
            1,
            "queue reservation is not enabled on this query-scheduler",
            "disabled",
        ),
        (
            "zero slots",
            false,
            false,
            "reservation-1",
            "test",
            0,
            "invalid slot count",
            "invalid",
        ),
        (
            "slots above math.MaxInt",
            false,
            false,
            "reservation-1",
            "test",
            u64::MAX,
            "invalid slot count",
            "invalid",
        ),
        (
            "empty reservation ID",
            false,
            false,
            "",
            "test",
            1,
            "invalid reservation ID",
            "invalid",
        ),
        (
            "tenant ID that is not valid UTF-8",
            false,
            false,
            "reservation-1",
            bad_tenant,
            1,
            &tenant_error.to_string(),
            "invalid",
        ),
        (
            "slots above the per-tenant limit",
            false,
            false,
            "reservation-1",
            "test",
            TEST_MAX_OUTSTANDING_PER_TENANT as u64 + 1,
            "the reservation requests more slots than the per-tenant queue cap",
            "slots_above_limit",
        ),
        (
            "duplicate reservation ID",
            false,
            true,
            "reservation-1",
            "test",
            1,
            "a reservation with this ID is already open",
            "duplicate",
        ),
    ] {
        let logs = Arc::new(LogBuffer::default());
        let test = setup_reservation_scheduler_with_logger(logs.clone(), |cfg| {
            cfg.queue_reservation_enabled = !disabled;
        })
        .await;
        let reg = test.registry.as_ref().unwrap();
        let (mut fl, init) = init_frontend_loop(&test, "frontend-1").await;
        assert_eq!(!disabled, init.queue_reservation_supported, "{name}");
        if reserve_first {
            reserve(&mut fl, "reservation-1", "test", 2).await;
        }
        let mut message = reserve_message(reservation_id, user, slots as usize);
        message.root_query_id = "root-1".to_string();
        let response = send_frontend_message(&mut fl, message).await;
        assert_eq!(
            SchedulerToFrontendStatus::ERROR as i32,
            response.status,
            "{name}"
        );
        assert_eq!(expected_error, response.error, "{name}");
        let logs_text = logs.contents();
        let invalid_logs: Vec<_> = logs_text
            .lines()
            .filter(|line| line.contains("msg=\"rejected an invalid reservation\""))
            .collect();
        if name == "tenant ID that is not valid UTF-8" {
            assert_eq!(1, invalid_logs.len(), "{logs_text}");
            assert!(invalid_logs[0]
                .contains("level=warn msg=\"rejected an invalid reservation\" addr=frontend-1 reservation_id=reservation-1 err="));
            assert!(invalid_logs[0].ends_with(" root_query_id=root-1"));
        } else {
            assert!(invalid_logs.is_empty(), "{name}: {logs_text}");
        }
        let expected_user = if name == "tenant ID that is not valid UTF-8" {
            ""
        } else {
            "test"
        };
        assert_eq!(
            1.0,
            metric_value(
                reg,
                "cortex_query_scheduler_reservations_rejected_total",
                &[("user", expected_user), ("reason", expected_reason)],
            ),
            "{name}"
        );
        if reserve_first {
            assert_eq!(vec![("test".to_string(), 2)], idle_slots(reg));
        } else {
            assert!(idle_slots(reg).is_empty(), "{name}");
        }
        assert_eq!(
            0,
            metric_count(reg, "cortex_query_scheduler_discarded_requests_total")
        );
    }
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_RejectedReserveLogsOnce
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_RejectedReserveLogsOnce() {
    let logs = Arc::new(LogBuffer::default());
    let test = setup_reservation_scheduler_with_logger(logs.clone(), |_| {}).await;
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut fl, "reservation-1", "test", 3).await;
    reserved(&mut fl, "reservation-1", "test", 10).await;
    let message = "rejected reservation because the tenant has too many outstanding requests";
    assert!(!logs.contents().contains(message));
    let mut rejected = reserve_message("reservation-2", "test", 4);
    rejected.root_query_id = "root-2".to_string();
    let response = send_frontend_message(&mut fl, rejected).await;
    assert_eq!(
        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32,
        response.status
    );
    let logs_text = logs.contents();
    assert_eq!(1, logs_text.matches(message).count());
    let rejection = logs_text
        .lines()
        .find(|line| line.contains(message))
        .unwrap();
    assert_eq!(
        format!("level=warn msg=\"{message}\" tenant=test addr=frontend-1 reservation_id=reservation-2 requested=4 queued=1 idle=2 max_tenant_queue_size={} root_query_id=root-2", TEST_MAX_OUTSTANDING_PER_TENANT),
        rejection
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_CloseOfUnknownReservationLogsAtDebug
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_CloseOfUnknownReservationLogsAtDebug() {
    let logs = Arc::new(LogBuffer::default());
    let test = setup_reservation_scheduler_with_logger(logs.clone(), |_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut fl, "reservation-1", "test", 1).await;
    complete(&mut fl, "reservation-1").await;
    let message = "no open reservation to close";
    assert!(!logs.contents().contains(message));
    let mut late_complete = complete_message("reservation-1");
    late_complete.root_query_id = "root-1".to_string();
    let response = send_frontend_message(&mut fl, late_complete).await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
    let response = send_frontend_message(&mut fl, abort_message("unknown")).await;
    assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
    let lines: Vec<_> = logs
        .contents()
        .lines()
        .filter(|line| line.contains(message))
        .map(str::to_string)
        .collect();
    assert_eq!(
        vec![
            format!("level=debug msg=\"{message}\" addr=frontend-1 reservation_id=reservation-1 outcome=completed root_query_id=root-1"),
            format!("level=debug msg=\"{message}\" addr=frontend-1 reservation_id=unknown outcome=aborted"),
        ],
        lines
    );
    assert_eq!(1.0, closed_count(reg, "completed"));
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_Metrics
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_Metrics() {
    let test = setup_reservation_scheduler(|_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    assert_eq!(
        1.0,
        metric_value(reg, "cortex_query_scheduler_queue_reservation_enabled", &[])
    );
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut fl, "reservation-1", "test", 2).await;
    assert_eq!(vec![("test".to_string(), 2)], idle_slots(reg));
    let response =
        send_frontend_message(&mut fl, reserve_message("reservation-2", "test", 4)).await;
    assert_eq!(
        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32,
        response.status
    );
    abort(&mut fl, "reservation-1").await;
    assert_eq!(
        0,
        metric_count(reg, "cortex_query_scheduler_discarded_requests_total")
    );
    assert_eq!(1.0, rejected_count(reg, "per_tenant_limit"));
    assert_eq!(
        1,
        histogram_sample_count(reg, "cortex_query_scheduler_reservation_slots")
    );
    assert_eq!(1.0, closed_count(reg, "aborted"));
    test.scheduler.cleanup_metrics_for_inactive_user("test");
    for name in [
        "cortex_query_scheduler_discarded_requests_total",
        "cortex_query_scheduler_reservations_rejected_total",
        "cortex_query_scheduler_reservations_closed_total",
    ] {
        assert_eq!(0, metric_count(reg, name), "{name}");
    }

    let test = setup_reservation_scheduler(|cfg| {
        cfg.queue_reservation_enabled = false;
    })
    .await;
    assert_eq!(
        0.0,
        metric_value(
            test.registry.as_ref().unwrap(),
            "cortex_query_scheduler_queue_reservation_enabled",
            &[]
        )
    );
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_CleanupKeepsTheIdleSlotsOfAnOpenReservation
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_CleanupKeepsTheIdleSlotsOfAnOpenReservation() {
    let test = setup_reservation_scheduler(|_| {}).await;
    let reg = test.registry.as_ref().unwrap();
    let (mut fl, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut fl, "reservation-1", "test", 2).await;
    test.scheduler.cleanup_metrics_for_inactive_user("test");
    assert_eq!(vec![("test".to_string(), 2)], idle_slots(reg));
    abort(&mut fl, "reservation-1").await;
    assert!(idle_slots(reg).is_empty());
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_CounterChangeAfterTenantCleanupKeepsTenantActive
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_CounterChangeAfterTenantCleanupKeepsTenantActive() {
    for mode in ["timeout", "complete", "abort"] {
        let test = setup_fast_cleanup_scheduler(Arc::new(NopLogger)).await;
        let _ = send_frontend_message_for_scheduler(
            &test.scheduler,
            "frontend-1",
            reserve_message("reservation-1", "test", 2),
        )
        .await;
        let _ = send_frontend_message_for_scheduler(
            &test.scheduler,
            "frontend-1",
            reserve_message("reservation-2", "test", TEST_MAX_OUTSTANDING_PER_TENANT),
        )
        .await;
        wait_until(Duration::from_secs(5), || {
            cleanup_count(&test.cleanups) > 0
                && !metric_exists(
                    &test.registry,
                    "cortex_query_scheduler_reservations_rejected_total",
                    &[("user", "test")],
                )
        })
        .await;
        let _guard = test.pause.lock();
        match mode {
            "timeout" => {
                test.scheduler
                    .reap_reservations_at(SystemTime::now() + Duration::from_secs(2 * 3600))
                    .await;
            }
            "complete" => {
                let response = send_frontend_message_for_scheduler(
                    &test.scheduler,
                    "frontend-1",
                    complete_message("reservation-1"),
                )
                .await;
                assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
            }
            _ => {
                let response = send_frontend_message_for_scheduler(
                    &test.scheduler,
                    "frontend-1",
                    abort_message("reservation-1"),
                )
                .await;
                assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
            }
        }
        assert_eq!(
            1,
            metric_count(
                &test.registry,
                "cortex_query_scheduler_reservations_closed_total"
            )
        );
        drop(_guard);
        wait_until(Duration::from_secs(5), || {
            metric_count(
                &test.registry,
                "cortex_query_scheduler_reservations_closed_total",
            ) == 0
        })
        .await;
    }
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_ActivityAfterTenantCleanupMarksTenantActive
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_ActivityAfterTenantCleanupMarksTenantActive() {
    for mode in ["insert", "admitted", "rejected"] {
        let test = setup_fast_cleanup_scheduler(Arc::new(NopLogger)).await;
        let _ = send_frontend_message_for_scheduler(
            &test.scheduler,
            "frontend-1",
            reserve_message("reservation-1", "test", 2),
        )
        .await;
        let _ = send_frontend_message_for_scheduler(
            &test.scheduler,
            "frontend-1",
            reserve_message("reservation-2", "test", TEST_MAX_OUTSTANDING_PER_TENANT),
        )
        .await;
        wait_until(Duration::from_secs(5), || {
            cleanup_count(&test.cleanups) > 0
                && !metric_exists(
                    &test.registry,
                    "cortex_query_scheduler_reservations_rejected_total",
                    &[("user", "test")],
                )
        })
        .await;
        let before = cleanup_count(&test.cleanups);
        match mode {
            "insert" => {
                let _ = test
                    .scheduler
                    .enqueue_request(
                        "frontend-1",
                        &reserved_enqueue("reservation-1", "test", 10),
                        &mimir_scheduler::scheduler_request::RequestContext::new(),
                    )
                    .await;
            }
            "admitted" => {
                let response = send_frontend_message_for_scheduler(
                    &test.scheduler,
                    "frontend-1",
                    reserve_message("reservation-3", "test", 1),
                )
                .await;
                assert_eq!(SchedulerToFrontendStatus::OK as i32, response.status);
            }
            _ => {
                let response = send_frontend_message_for_scheduler(
                    &test.scheduler,
                    "frontend-1",
                    reserve_message("reservation-3", "test", TEST_MAX_OUTSTANDING_PER_TENANT),
                )
                .await;
                assert_eq!(
                    SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32,
                    response.status
                );
            }
        }
        wait_until(Duration::from_secs(5), || {
            cleanup_count(&test.cleanups) > before
        })
        .await;
    }
}

async fn send_frontend_message_for_scheduler(
    scheduler: &Scheduler,
    frontend_addr: &str,
    message: FrontendToScheduler,
) -> SchedulerToFrontend {
    let message_type = message.r#type;
    let mut io = SchedulerIo::new(message);
    match message_type {
        x if x == mimir_proto::schedulerpb::FrontendToSchedulerType::RESERVE as i32 => {
            scheduler
                .create_reservation(frontend_addr, &io.message)
                .await
        }
        x if x
            == mimir_proto::schedulerpb::FrontendToSchedulerType::COMPLETE_RESERVATION as i32 =>
        {
            scheduler
                .close_reservation(frontend_addr, &io.message, ReservationOutcome::Completed)
                .await
        }
        x if x == mimir_proto::schedulerpb::FrontendToSchedulerType::CANCEL as i32 => {
            scheduler
                .close_reservation(frontend_addr, &io.message, ReservationOutcome::Aborted)
                .await
        }
        _ => {
            io.sent = true;
            let _ = scheduler
                .frontend_connected_for_test(&FrontendToScheduler {
                    r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::INIT as i32,
                    frontend_address: frontend_addr.to_string(),
                    ..Default::default()
                })
                .await;
            let _ = scheduler
                .enqueue_request(
                    frontend_addr,
                    &io.message,
                    &mimir_scheduler::scheduler_request::RequestContext::new(),
                )
                .await;
            SchedulerToFrontend {
                status: SchedulerToFrontendStatus::OK as i32,
                error: String::new(),
                queue_reservation_supported: false,
            }
        }
    }
}

struct SchedulerIo {
    message: FrontendToScheduler,
    sent: bool,
}

impl SchedulerIo {
    fn new(message: FrontendToScheduler) -> Self {
        Self {
            message,
            sent: false,
        }
    }
}

// Upstream: pkg/scheduler/scheduler_test.go::TestSchedulerQueueReservation_FailedReserveReply
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn TestSchedulerQueueReservation_FailedReserveReply() {
    let test = setup_reservation_scheduler(|_| {}).await;
    let other = init_frontend_loop(&test, "frontend-1").await;

    let mut io = ScriptedFrontendLoop::new(vec![
        (
            FrontendToScheduler {
                r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::INIT as i32,
                frontend_address: "frontend-1".to_string(),
                ..Default::default()
            },
            false,
        ),
        (reserve_message("reservation-1", "test", 2), true),
    ]);
    let err = test
        .scheduler
        .frontend_loop_with_io(&mut io)
        .await
        .unwrap_err();
    assert_eq!("failed reply", err.message());
    assert_eq!(1.0, test.scheduler.get_connected_frontend_clients_metric());
    assert_eq!(
        1.0,
        closed_count(test.registry.as_ref().unwrap(), "aborted")
    );
    assert!(idle_slots(test.registry.as_ref().unwrap()).is_empty());
    let (mut other, _) = other;
    reserve(
        &mut other,
        "reservation-2",
        "test",
        TEST_MAX_OUTSTANDING_PER_TENANT,
    )
    .await;

    let test = setup_reservation_scheduler(|_| {}).await;
    let (mut other, _) = init_frontend_loop(&test, "frontend-1").await;
    reserve(&mut other, "reservation-1", "test", 2).await;
    let mut io = ScriptedFrontendLoop::new(vec![
        (
            FrontendToScheduler {
                r#type: mimir_proto::schedulerpb::FrontendToSchedulerType::INIT as i32,
                frontend_address: "frontend-1".to_string(),
                ..Default::default()
            },
            false,
        ),
        (reserve_message("reservation-1", "test", 2), true),
    ]);
    let err = test
        .scheduler
        .frontend_loop_with_io(&mut io)
        .await
        .unwrap_err();
    assert_eq!("failed reply", err.message());
    assert_eq!(
        0.0,
        metric_count(
            test.registry.as_ref().unwrap(),
            "cortex_query_scheduler_reservations_closed_total"
        ) as f64
    );
    assert_eq!(
        vec![("test".to_string(), 2)],
        idle_slots(test.registry.as_ref().unwrap())
    );
    reserved(&mut other, "reservation-1", "test", 10).await;
}

struct ScriptedFrontendLoop {
    messages: Vec<(FrontendToScheduler, bool)>,
    index: usize,
    sends: usize,
}

impl ScriptedFrontendLoop {
    fn new(messages: Vec<(FrontendToScheduler, bool)>) -> Self {
        Self {
            messages,
            index: 0,
            sends: 0,
        }
    }
}

#[async_trait::async_trait]
impl mimir_scheduler::scheduler::FrontendLoopIo for ScriptedFrontendLoop {
    async fn recv(&mut self) -> Result<Option<FrontendToScheduler>, tonic::Status> {
        let Some((message, _)) = self.messages.get(self.index).cloned() else {
            return Ok(None);
        };
        self.index += 1;
        Ok(Some(message))
    }

    async fn send(&mut self, _message: SchedulerToFrontend) -> Result<(), tonic::Status> {
        let fail = self
            .messages
            .get(self.sends)
            .map(|(_, fail)| *fail)
            .unwrap_or(false);
        self.sends += 1;
        if fail {
            Err(tonic::Status::unknown("failed reply"))
        } else {
            Ok(())
        }
    }
}

// Upstream: pkg/scheduler/scheduler_test.go::TestConfig_Validate_RejectsNonPositiveQueueReservationTimeout
#[test]
fn TestConfig_Validate_RejectsNonPositiveQueueReservationTimeout() {
    for timeout in [Duration::ZERO, Duration::from_secs(1)] {
        let mut cfg = Config {
            queue_reservation_enabled: true,
            queue_reservation_timeout: timeout,
            ..Config::default()
        };
        if timeout == Duration::ZERO {
            assert!(cfg.validate().is_err());
        } else {
            assert!(cfg.validate().is_ok());
        }
        cfg.queue_reservation_enabled = false;
        assert!(cfg.validate().is_ok());
    }
}
