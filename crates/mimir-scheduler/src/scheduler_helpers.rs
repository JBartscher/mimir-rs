//! Shared helpers for frontend/querier loops.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler.go

use std::time::{Duration, SystemTime};

use mimir_common::logging::{LogLevel, Logger};
use mimir_common::queue::QueueError;
use mimir_common::rootqueryid;
use mimir_proto::schedulerpb::{SchedulerToFrontend, SchedulerToFrontendStatus};
use tonic::Status;

use crate::active_users::ActiveUsersCleanupService;
use crate::metrics::SchedulerMetrics;
use crate::scheduler_queue::SchedulerQueue;
use crate::scheduler_request::RequestContext;

pub fn queue_error_response(error: Option<&QueueError>) -> SchedulerToFrontend {
    let Some(error) = error else {
        return SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            error: String::new(),
            queue_reservation_supported: false,
        };
    };
    let text = error.to_string();
    match error {
        QueueError::TooManyRequests | QueueError::ReservationRejected(_) => SchedulerToFrontend {
            status: SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32,
            error: String::new(),
            queue_reservation_supported: false,
        },
        QueueError::Stopped => SchedulerToFrontend {
            status: SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
            error: String::new(),
            queue_reservation_supported: false,
        },
        QueueError::ReservationNotFound => SchedulerToFrontend {
            status: SchedulerToFrontendStatus::RESERVATION_NOT_FOUND as i32,
            error: text,
            queue_reservation_supported: false,
        },
        _ if text.contains("queue is stopped") => SchedulerToFrontend {
            status: SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
            error: String::new(),
            queue_reservation_supported: false,
        },
        _ if text.contains("too many outstanding requests") => SchedulerToFrontend {
            status: SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32,
            error: String::new(),
            queue_reservation_supported: false,
        },
        _ if text.contains("no reservation is open with this ID") => SchedulerToFrontend {
            status: SchedulerToFrontendStatus::RESERVATION_NOT_FOUND as i32,
            error: text,
            queue_reservation_supported: false,
        },
        _ => SchedulerToFrontend {
            status: SchedulerToFrontendStatus::ERROR as i32,
            error: text,
            queue_reservation_supported: false,
        },
    }
}

pub fn cancel_reason(ctx: &RequestContext) -> String {
    match ctx.cause() {
        Some(cause) if cause.is_frontend_disconnected() => "frontend_disconnected".to_string(),
        _ => "frontend_cancelled".to_string(),
    }
}

pub fn frontend_error_forward_outcome(ctx: &RequestContext, err: &Status) -> String {
    match err.code() {
        tonic::Code::FailedPrecondition => "frontend_not_waiting".to_string(),
        tonic::Code::Cancelled => {
            if ctx.is_cancelled() {
                cancelled_request_error_forward_outcome(ctx)
            } else {
                "other".to_string()
            }
        }
        tonic::Code::Unavailable => "unavailable".to_string(),
        _ => "other".to_string(),
    }
}

pub fn cancelled_request_error_forward_outcome(ctx: &RequestContext) -> String {
    match ctx.cause() {
        Some(cause) if cause.is_frontend_disconnected() => "frontend_disconnected".to_string(),
        _ => "frontend_not_waiting".to_string(),
    }
}

pub fn log_queue_reservation_error(
    logger: &dyn Logger,
    msg: &str,
    error: &QueueError,
    keyvals: &[(&str, &str)],
) {
    let level = if matches!(error, QueueError::Stopped) {
        LogLevel::Debug
    } else {
        LogLevel::Error
    };
    let error_text = error.to_string();
    let mut fields = vec![("msg", msg), ("err", error_text.as_str())];
    fields.extend_from_slice(keyvals);
    logger.log(level, &fields);
}

pub fn warn_log(logger: &dyn Logger, fields: &[String]) {
    let pairs: Vec<(&str, &str)> = fields
        .chunks(2)
        .filter(|chunk| chunk.len() == 2)
        .map(|chunk| (chunk[0].as_str(), chunk[1].as_str()))
        .collect();
    logger.log(LogLevel::Warn, &pairs);
}

pub fn debug_log(logger: &dyn Logger, fields: &[String]) {
    let pairs: Vec<(&str, &str)> = fields
        .chunks(2)
        .filter(|chunk| chunk.len() == 2)
        .map(|chunk| (chunk[0].as_str(), chunk[1].as_str()))
        .collect();
    logger.log(LogLevel::Debug, &pairs);
}

fn log_reaped_reservations(
    closed: Vec<mimir_common::queue::ClosedReservation>,
    metrics: &SchedulerMetrics,
    active_users: &ActiveUsersCleanupService,
    logger: &dyn Logger,
) {
    for closed in closed {
        metrics
            .reservations_closed
            .with_label_values(&[&closed.tenant_id, closed.outcome.as_str()])
            .inc();
        active_users.update_user_timestamp(&closed.tenant_id, SystemTime::now());
        warn_log(
            logger,
            &rootqueryid::append_log_fields(
                vec![
                    "msg".into(),
                    "reservation timed out, so the query-scheduler released its idle slots".into(),
                    "tenant".into(),
                    closed.tenant_id.clone(),
                    "reservation_id".into(),
                    closed.id.clone(),
                    "inserted".into(),
                    closed.inserted.to_string(),
                    "released".into(),
                    closed.released.to_string(),
                ],
                &closed.root_query_id,
            ),
        );
    }
}

pub async fn reap_reservations_at(
    queue: &SchedulerQueue,
    metrics: &SchedulerMetrics,
    active_users: &ActiveUsersCleanupService,
    logger: &dyn Logger,
    now: SystemTime,
    timeout: Duration,
) {
    match queue.reap_reservations(now, timeout).await {
        Ok(expired) => log_reaped_reservations(expired, metrics, active_users, logger),
        Err(error) => {
            log_queue_reservation_error(
                logger,
                "failed to reap the expired reservations",
                &error,
                &[],
            );
        }
    }
}
