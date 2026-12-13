//! Ported from github.com/grafana/mimir/pkg/frontend/v2/queue_reservation.go.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_common::rootqueryid;
use mimir_proto::schedulerpb::SchedulerToFrontendStatus;
use parking_lot::Mutex;
use tokio::sync::{mpsc, Notify};

use crate::v2::frontend::{
    CancelRequest, EnqueueResult, EnqueueStatus, Frontend, FrontendError, FrontendRequest,
    FrontendRequestPayload, RequestContext, SharedReceiver, ENQUEUE_OUTCOME_CANCELLED,
    ENQUEUE_OUTCOME_ENQUEUED, ENQUEUE_OUTCOME_INVALID_REQUEST, ENQUEUE_OUTCOME_RESERVATION_LOST,
    ENQUEUE_OUTCOME_RESERVATION_TIMED_OUT, ENQUEUE_OUTCOME_RETRIES_EXHAUSTED,
    ENQUEUE_OUTCOME_SCHEDULER_ERROR, ENQUEUE_OUTCOME_TOO_MANY_REQUESTS,
};
use crate::v2::frontend_scheduler_worker::FrontendSchedulerWorker;

pub const RESERVATION_OUTCOME_OK: &str = "ok";
pub const RESERVATION_OUTCOME_TOO_MANY_REQUESTS: &str = "too_many_requests";
pub const RESERVATION_OUTCOME_SHUTTING_DOWN: &str = "shutting_down";
pub const RESERVATION_OUTCOME_SCHEDULER_ERROR: &str = "scheduler_error";
pub const RESERVATION_OUTCOME_SEND_FAILED: &str = "send_failed";

pub const ERR_REMOTE_EXECUTION_RESERVATION_SCOPE_SEALED: &str =
    "remote execution group registered after the reservation scope was sealed";
pub const ERR_REMOTE_EXECUTION_RESERVATION_SCOPE_CLOSED: &str =
    "remote execution group registered after the reservation scope was closed";

pub type BoxReservationFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

pub trait Reservation: Send + Sync {
    fn close(&self, aborted: bool);
}

pub trait ScopeReservation: Reservation {
    fn enqueue(
        self: Arc<Self>,
        ctx: RequestContext,
        freq: Arc<FrontendRequest>,
    ) -> BoxReservationFuture<'static, Result<mpsc::Sender<CancelRequest>, FrontendError>>;

    fn as_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
}

#[derive(Clone)]
pub struct QueueReservationScopeMember {
    pub(crate) scope: Arc<QueueReservationScopeInner>,
}

pub struct QueueReservationScopeInner {
    mu: Mutex<QueueReservationScopeState>,
}

struct QueueReservationScopeState {
    groups: usize,
    sealed: bool,
    closed: bool,
    reservation: Option<Arc<dyn ScopeReservation>>,
}

#[derive(Clone, Default)]
pub struct QueueReservationScope {
    pub(crate) inner: Arc<QueueReservationScopeInner>,
}

impl Default for QueueReservationScopeInner {
    fn default() -> Self {
        Self {
            mu: Mutex::new(QueueReservationScopeState {
                groups: 0,
                sealed: false,
                closed: false,
                reservation: None,
            }),
        }
    }
}

impl QueueReservationScope {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self) -> Result<QueueReservationScopeMember, FrontendError> {
        let mut state = self.inner.mu.lock();
        if state.closed {
            return Err(FrontendError::message(
                ERR_REMOTE_EXECUTION_RESERVATION_SCOPE_CLOSED,
            ));
        }
        if state.sealed {
            return Err(FrontendError::message(
                ERR_REMOTE_EXECUTION_RESERVATION_SCOPE_SEALED,
            ));
        }
        state.groups += 1;
        Ok(QueueReservationScopeMember {
            scope: self.inner.clone(),
        })
    }

    pub fn close(&self, aborted: bool) {
        let reservation = {
            let mut state = self.inner.mu.lock();
            state.closed = true;
            state.reservation.clone()
        };
        if let Some(reservation) = reservation {
            reservation.close(aborted);
        }
    }

    pub fn groups(&self) -> usize {
        self.inner.mu.lock().groups
    }

    pub fn is_sealed(&self) -> bool {
        self.inner.mu.lock().sealed
    }

    pub fn is_closed(&self) -> bool {
        self.inner.mu.lock().closed
    }
}

impl QueueReservationScopeMember {
    pub fn seal_and_reserve(
        &self,
        new_reservation: impl FnOnce(usize) -> Option<Arc<dyn ScopeReservation>>,
    ) -> Option<Arc<dyn ScopeReservation>> {
        let mut state = self.scope.mu.lock();
        if !state.sealed {
            state.sealed = true;
            if !state.closed {
                state.reservation = new_reservation(state.groups);
            }
        }
        state.reservation.clone()
    }
}

pub fn context_with_reservation_scope(
    ctx: &RequestContext,
    scope: QueueReservationScope,
) -> RequestContext {
    ctx.with_value(crate::v2::frontend::reservation_scope_key(), scope)
}

pub fn reservation_scope_from_context(ctx: &RequestContext) -> Option<QueueReservationScope> {
    ctx.value::<QueueReservationScope>(crate::v2::frontend::reservation_scope_key())
        .map(|scope| (*scope).clone())
}

pub fn context_with_reservation_member(
    ctx: &RequestContext,
    member: QueueReservationScopeMember,
) -> RequestContext {
    ctx.with_value(crate::v2::frontend::reservation_member_key(), member)
}

pub fn reservation_member_from_context(
    ctx: &RequestContext,
) -> Option<QueueReservationScopeMember> {
    ctx.value::<QueueReservationScopeMember>(crate::v2::frontend::reservation_member_key())
        .map(|member| (*member).clone())
}

pub struct ReserveRequest {
    pub user_id: String,
    pub root_query_id: String,
    pub reservation_id: String,
    pub slots: usize,
    pub reply: mpsc::Sender<ReserveResult>,
}

#[derive(Clone)]
pub struct ReserveResult {
    pub worker: Option<FrontendSchedulerWorker>,
    pub streams_gone: Option<SharedReceiver<()>>,
    pub transport_err: Option<FrontendError>,
    pub status: SchedulerToFrontendStatus,
    pub scheduler_err: String,
}

pub struct QueueReservation {
    pub(crate) frontend: Arc<Frontend>,
    pub(crate) user_id: String,
    pub(crate) root_query_id: String,
    pub(crate) slots: usize,
    pub(crate) all_streams_gone: SharedReceiver<()>,
    pub(crate) done: Arc<Notify>,
    done_flag: AtomicBool,
    pub(crate) worker: Mutex<Option<FrontendSchedulerWorker>>,
    pub(crate) reservation_id: Mutex<String>,
    pub(crate) streams_gone: Mutex<Option<SharedReceiver<()>>>,
    pub(crate) plain_path: AtomicBool,
    pub(crate) err: Mutex<Option<FrontendError>>,
    pub(crate) err_outcome: Mutex<String>,
    mu: Mutex<QueueReservationCloseState>,
}

#[derive(Default)]
struct QueueReservationCloseState {
    closed: bool,
    close_aborted: bool,
    close_sent: bool,
}

impl QueueReservation {
    pub fn new(
        frontend: Arc<Frontend>,
        user_id: String,
        root_query_id: String,
        slots: usize,
        all_streams_gone: SharedReceiver<()>,
    ) -> Self {
        Self {
            frontend,
            user_id,
            root_query_id,
            slots,
            all_streams_gone,
            done: Arc::new(Notify::new()),
            done_flag: AtomicBool::new(false),
            worker: Mutex::new(None),
            reservation_id: Mutex::new(String::new()),
            streams_gone: Mutex::new(None),
            plain_path: AtomicBool::new(false),
            err: Mutex::new(None),
            err_outcome: Mutex::new(String::new()),
            mu: Mutex::new(QueueReservationCloseState::default()),
        }
    }

    pub fn start(self: &Arc<Self>, ctx: RequestContext) {
        let this = self.clone();
        tokio::spawn(async move {
            this.run(ctx).await;
        });
    }

    pub async fn wait_done(&self) {
        let mut notified = std::pin::pin!(self.done.notified());
        notified.as_mut().enable();
        if self.done_flag.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }

    fn finish_done(&self) {
        self.done_flag.store(true, Ordering::Release);
        self.done.notify_waiters();
    }

    pub fn worker(&self) -> Option<FrontendSchedulerWorker> {
        self.worker.lock().clone()
    }

    pub fn reservation_id(&self) -> String {
        self.reservation_id.lock().clone()
    }

    pub fn streams_gone(&self) -> Option<SharedReceiver<()>> {
        self.streams_gone.lock().clone()
    }

    pub fn is_plain_path(&self) -> bool {
        self.plain_path.load(Ordering::Acquire)
    }

    pub fn error(&self) -> Option<FrontendError> {
        self.err.lock().clone()
    }

    pub fn outcome(&self) -> String {
        self.err_outcome.lock().clone()
    }

    pub fn slots(&self) -> usize {
        self.slots
    }

    pub fn root_query_id(&self) -> &str {
        &self.root_query_id
    }

    #[doc(hidden)]
    pub fn set_worker_for_test(&self, worker: FrontendSchedulerWorker) {
        *self.worker.lock() = Some(worker);
    }

    #[doc(hidden)]
    pub fn finish_done_for_test(&self) {
        self.finish_done();
    }

    #[doc(hidden)]
    pub fn set_reservation_id_for_test(&self, reservation_id: &str) {
        *self.reservation_id.lock() = reservation_id.to_string();
    }

    pub async fn run(self: &Arc<Self>, ctx: RequestContext) {
        let max_attempts = self.frontend.cfg.worker_concurrency + 1;
        for _ in 0..max_attempts {
            let reservation_id = new_reservation_id();
            match self.reserve(&ctx, reservation_id.clone()).await {
                Err(FrontendError::NoReservationStreams) => {
                    self.plain_path.store(true, Ordering::Release);
                    self.finish_done();
                    return;
                }
                Err(err) => {
                    *self.err.lock() = Some(err);
                    *self.err_outcome.lock() = ENQUEUE_OUTCOME_CANCELLED.to_string();
                    self.finish_done();
                    return;
                }
                Ok(result) => {
                    if let Some(err) = result.transport_err {
                        self.frontend
                            .queue_reservations
                            .with_label_values(&[RESERVATION_OUTCOME_SEND_FAILED])
                            .inc();
                        let _ = err;
                        if let Some(worker) = result.worker {
                            self.frontend.close_reservation(
                                &worker,
                                &reservation_id,
                                &self.root_query_id,
                                true,
                            );
                        }
                        continue;
                    }
                    match result.status {
                        SchedulerToFrontendStatus::OK => {
                            self.frontend
                                .queue_reservations
                                .with_label_values(&[RESERVATION_OUTCOME_OK])
                                .inc();
                            let (closed, aborted) = {
                                let state = self.mu.lock();
                                *self.worker.lock() = result.worker;
                                *self.reservation_id.lock() = reservation_id.clone();
                                *self.streams_gone.lock() = result.streams_gone;
                                (state.closed, state.close_aborted)
                            };
                            self.finish_done();
                            if closed {
                                self.send_close(aborted);
                            }
                            return;
                        }
                        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT => {
                            self.frontend
                                .queue_reservations
                                .with_label_values(&[RESERVATION_OUTCOME_TOO_MANY_REQUESTS])
                                .inc();
                            *self.err.lock() = Some(FrontendError::too_many_requests(
                                "too many outstanding requests",
                            ));
                            *self.err_outcome.lock() =
                                ENQUEUE_OUTCOME_TOO_MANY_REQUESTS.to_string();
                            self.finish_done();
                            return;
                        }
                        SchedulerToFrontendStatus::SHUTTING_DOWN => {
                            self.frontend
                                .queue_reservations
                                .with_label_values(&[RESERVATION_OUTCOME_SHUTTING_DOWN])
                                .inc();
                            continue;
                        }
                        SchedulerToFrontendStatus::ERROR => {
                            self.frontend
                                .queue_reservations
                                .with_label_values(&[RESERVATION_OUTCOME_SCHEDULER_ERROR])
                                .inc();
                            self.plain_path.store(true, Ordering::Release);
                            self.finish_done();
                            return;
                        }
                        _ => {
                            self.frontend
                                .queue_reservations
                                .with_label_values(&[RESERVATION_OUTCOME_SCHEDULER_ERROR])
                                .inc();
                            if let Some(worker) = result.worker {
                                self.frontend.close_reservation(
                                    &worker,
                                    &reservation_id,
                                    &self.root_query_id,
                                    true,
                                );
                            }
                            continue;
                        }
                    }
                }
            }
        }
        *self.err.lock() = Some(FrontendError::internal("failed to enqueue request"));
        *self.err_outcome.lock() = ENQUEUE_OUTCOME_RETRIES_EXHAUSTED.to_string();
        self.finish_done();
    }

    async fn reserve(
        self: &Arc<Self>,
        ctx: &RequestContext,
        reservation_id: String,
    ) -> Result<ReserveResult, FrontendError> {
        let (reply_tx, mut reply_rx) = mpsc::channel(1);
        let request = ReserveRequest {
            user_id: self.user_id.clone(),
            root_query_id: self.root_query_id.clone(),
            reservation_id: reservation_id.clone(),
            slots: self.slots,
            reply: reply_tx,
        };
        tokio::select! {
            _ = ctx.cancelled() => return Err(ctx.cause()),
            _ = self.all_streams_gone.recv() => return Err(FrontendError::NoReservationStreams),
            result = self.frontend.reserve_requests.send_async(request) => {
                if result.is_err() {
                    return Err(FrontendError::NoReservationStreams);
                }
            }
        }
        tokio::select! {
            result = reply_rx.recv() => {
                Ok(result.unwrap_or(ReserveResult {
                    worker: None,
                    streams_gone: None,
                    transport_err: Some(FrontendError::StreamClosed),
                    status: SchedulerToFrontendStatus::ERROR,
                    scheduler_err: String::new(),
                }))
            }
            _ = ctx.cancelled() => {
                let this = self.clone();
                let reservation_id = reservation_id.clone();
                tokio::spawn(async move {
                    if let Some(result) = reply_rx.recv().await {
                        if result.transport_err.is_some() || !reservation_rejected(result.status) {
                            if let Some(worker) = result.worker {
                                this.frontend.close_reservation(
                                    &worker,
                                    &reservation_id,
                                    &this.root_query_id,
                                    true,
                                );
                            }
                        }
                    }
                });
                Err(ctx.cause())
            }
        }
    }

    async fn enqueue_impl(
        self: Arc<Self>,
        ctx: RequestContext,
        freq: Arc<FrontendRequest>,
    ) -> Result<mpsc::Sender<CancelRequest>, FrontendError> {
        self.wait_done().await;
        if self.is_plain_path() {
            return self.frontend.enqueue_request_with_retries(&ctx, freq).await;
        }

        let mut outcome = ENQUEUE_OUTCOME_RESERVATION_LOST.to_string();
        let result = self.enqueue_reserved(&ctx, freq, &mut outcome).await;
        self.frontend
            .enqueue_requests
            .with_label_values(&[&outcome])
            .inc();
        result
    }

    async fn enqueue_reserved(
        &self,
        ctx: &RequestContext,
        freq: Arc<FrontendRequest>,
        outcome: &mut String,
    ) -> Result<mpsc::Sender<CancelRequest>, FrontendError> {
        if ctx.is_cancelled() {
            *outcome = ENQUEUE_OUTCOME_CANCELLED.to_string();
            return Err(ctx.cause());
        }
        if let Some(err) = self.error() {
            *outcome = self.outcome();
            if outcome.is_empty() {
                *outcome = ENQUEUE_OUTCOME_RESERVATION_LOST.to_string();
            }
            return Err(err);
        }
        let Some(worker) = self.worker() else {
            self.abort();
            return Err(FrontendError::internal("failed to enqueue request"));
        };
        let reservation_id = self.reservation_id();
        let streams_gone = self.streams_gone();
        let request = freq.with_reservation(reservation_id.clone());

        let reserved_requests = worker.reserved_requests();
        tokio::select! {
            _ = ctx.cancelled() => {
                *outcome = ENQUEUE_OUTCOME_CANCELLED.to_string();
                return Err(ctx.cause());
            }
            _ = worker.wait_stopped() => {
                self.abort();
                return Err(FrontendError::internal("failed to enqueue request"));
            }
            _ = wait_receiver_closed(streams_gone.clone()) => {
                self.abort();
                return Err(FrontendError::internal("failed to enqueue request"));
            }
            result = reserved_requests.send_async(request.clone()) => {
                if result.is_err() {
                    self.abort();
                    return Err(FrontendError::internal("failed to enqueue request"));
                }
            }
        }

        // Once the ENQUEUE is sent, the worker normally replies with its outcome.
        // If its stream dies first, no reply is coming; abort instead of waiting forever.
        let enq_res = tokio::select! {
            _ = worker.wait_stopped() => {
                self.abort();
                return Err(FrontendError::internal("failed to enqueue request"));
            }
            _ = wait_receiver_closed(streams_gone.clone()) => {
                self.abort();
                return Err(FrontendError::internal("failed to enqueue request"));
            }
            enq_res = request.recv_enqueue() => enq_res,
        };
        // Read the outcome before checking ctx, so a failure always aborts the reservation.
        let Some(enq_res) = enq_res else {
            self.abort();
            return Err(FrontendError::internal("failed to enqueue request"));
        };
        if enq_res.status == EnqueueStatus::WaitForResponse {
            *outcome = ENQUEUE_OUTCOME_ENQUEUED.to_string();
            return Ok(enq_res.cancel_ch.unwrap_or_else(|| worker.cancel_sender()));
        }

        let close_sent = self.mu.lock().close_sent;
        let streams_lost = streams_gone.as_ref().is_some_and(SharedReceiver::is_closed);
        self.abort();

        if ctx.is_cancelled() {
            *outcome = ENQUEUE_OUTCOME_CANCELLED.to_string();
            return Err(ctx.cause());
        }

        match enq_res.status {
            EnqueueStatus::Failed => {
                if let Some(client_err) = enq_res.client_err {
                    *outcome = ENQUEUE_OUTCOME_INVALID_REQUEST.to_string();
                    return Err(FrontendError::httpgrpc(
                        400,
                        format!("failed to enqueue request: {client_err}"),
                    ));
                }
            }
            EnqueueStatus::SchedulerReturnedError => {
                *outcome = ENQUEUE_OUTCOME_SCHEDULER_ERROR.to_string();
                return Err(FrontendError::internal(enq_res.scheduler_err));
            }
            EnqueueStatus::ReservationNotFound => {
                if close_sent {
                    *outcome = ENQUEUE_OUTCOME_CANCELLED.to_string();
                } else if !streams_lost {
                    *outcome = ENQUEUE_OUTCOME_RESERVATION_TIMED_OUT.to_string();
                }
                return Err(FrontendError::internal(enq_res.scheduler_err));
            }
            EnqueueStatus::TooManyRequests => {
                *outcome = ENQUEUE_OUTCOME_TOO_MANY_REQUESTS.to_string();
            }
            EnqueueStatus::WaitForResponse => {}
        }
        Err(FrontendError::internal("failed to enqueue request"))
    }

    pub fn close(&self, aborted: bool) {
        let granted = {
            let mut state = self.mu.lock();
            state.closed = true;
            state.close_aborted = aborted;
            self.worker().is_some()
        };
        if granted {
            self.send_close(aborted);
        }
    }

    pub fn abort(&self) {
        self.send_close(true);
    }

    fn send_close(&self, aborted: bool) {
        let worker = {
            let mut state = self.mu.lock();
            if state.close_sent {
                return;
            }
            state.close_sent = true;
            self.worker()
        };
        let Some(worker) = worker else {
            return;
        };
        self.frontend.close_reservation(
            &worker,
            &self.reservation_id(),
            &self.root_query_id,
            aborted,
        );
    }
}

impl Reservation for QueueReservation {
    fn close(&self, aborted: bool) {
        QueueReservation::close(self, aborted);
    }
}

impl ScopeReservation for QueueReservation {
    fn enqueue(
        self: Arc<Self>,
        ctx: RequestContext,
        freq: Arc<FrontendRequest>,
    ) -> BoxReservationFuture<'static, Result<mpsc::Sender<CancelRequest>, FrontendError>> {
        Box::pin(async move { self.enqueue_impl(ctx, freq).await })
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

pub fn reservation_rejected(status: SchedulerToFrontendStatus) -> bool {
    matches!(
        status,
        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT
            | SchedulerToFrontendStatus::SHUTTING_DOWN
            | SchedulerToFrontendStatus::ERROR
    )
}

async fn wait_receiver_closed(receiver: Option<SharedReceiver<()>>) {
    match receiver {
        Some(receiver) => {
            while !receiver.is_closed() {
                tokio::task::yield_now().await;
            }
        }
        None => std::future::pending::<()>().await,
    }
}

pub(crate) fn new_reservation_id() -> String {
    rootqueryid::new()
}

pub fn cancel_request_for_reservation(
    reservation_id: &str,
    root_query_id: &str,
    complete: bool,
) -> CancelRequest {
    CancelRequest {
        query_id: 0,
        reservation_id: reservation_id.to_string(),
        root_query_id: root_query_id.to_string(),
        complete,
    }
}

pub fn outcome_for_error(err: &FrontendError) -> String {
    match err {
        FrontendError::Canceled(_) => ENQUEUE_OUTCOME_CANCELLED.to_string(),
        FrontendError::Api(api)
            if api.error_type == crate::v2::frontend::ApiErrorKind::TooManyRequests =>
        {
            ENQUEUE_OUTCOME_TOO_MANY_REQUESTS.to_string()
        }
        FrontendError::Api(_) => ENQUEUE_OUTCOME_SCHEDULER_ERROR.to_string(),
        _ => ENQUEUE_OUTCOME_RESERVATION_LOST.to_string(),
    }
}

pub fn empty_headers() -> HashMap<String, Vec<String>> {
    HashMap::new()
}

pub fn reservation_duration_ms(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

pub fn enqueue_result_from_status(status: EnqueueStatus, scheduler_err: String) -> EnqueueResult {
    EnqueueResult {
        status,
        scheduler_err,
        ..EnqueueResult::new(status)
    }
}

pub fn payload_reservation_id(payload: &FrontendRequestPayload) -> String {
    match payload {
        FrontendRequestPayload::Empty => String::new(),
        FrontendRequestPayload::Http(_) => String::new(),
        FrontendRequestPayload::Protobuf { .. } => String::new(),
    }
}
