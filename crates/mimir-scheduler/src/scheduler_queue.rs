//! Scheduler-specific wrapper around the generic request queue.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler_queue.go

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, SystemTime};

use mimir_common::queue::consumer_connections::ConsumerWorkerDequeueRequest;
use mimir_common::queue::{
    ConsumerWorkerConn, MaxQueueLengthGauge, Queue, QueueError, Reservation, ReservationKey,
    ReservationMetrics, TenantIndex,
};
use mimir_common::services::{
    basic_service, FailureWatcher, ManagedBasicService, Service, ServiceContext, ServiceError,
    State,
};
use mimir_common::tenant::parse_tenant_ids;
use prometheus::{CounterVec, GaugeVec, Histogram};

use crate::query_component_utilization::QueryComponentUtilization;
use crate::scheduler_request::SchedulerRequest;
use crate::summary::SummaryVec;

/// A dispatcher's successful channel send need not mean the worker loop actually
/// received the item: the stream may have closed with its reply still buffered.
struct Handoff {
    request: Option<SchedulerRequest>,
    admitted: Arc<AtomicBool>,
    scheduler: Weak<crate::scheduler::Scheduler>,
}

impl Drop for Handoff {
    fn drop(&mut self) {
        if !self.admitted.load(Ordering::Acquire) {
            return;
        }
        if let (Some(req), Some(scheduler)) = (self.request.take(), self.scheduler.upgrade()) {
            // No queue lock or receiver destructor waits for frontend I/O.
            tokio::spawn(async move { scheduler.fail_abandoned_handoff(req).await });
        }
    }
}

pub trait Limits: Send + Sync {
    fn max_queriers_per_user(&self, user: &str) -> i64;
}


/// Runs a queue operation that blocks until the queue dispatcher answers.
///
/// The queue's dispatcher is an async task, so the blocking queue RPC must not run on a runtime
/// worker thread. Tokio's bounded blocking pool keeps the dispatcher making progress without
/// creating an OS thread per operation.
async fn run_queue_op<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(f).await {
        Ok(value) => value,
        Err(error) => std::panic::resume_unwind(error.into_panic()),
    }
}


pub(crate) struct SchedulerQueueInner {
    pub(crate) queue: Queue,
    pub(crate) query_component_utilization: Arc<QueryComponentUtilization>,
    limits: Arc<dyn Limits>,
    service: OnceLock<Arc<ManagedBasicService>>,
    subservices_watcher: Arc<FailureWatcher>,
}

#[derive(Clone)]
pub struct SchedulerQueue {
    pub(crate) inner: Arc<SchedulerQueueInner>,
}

impl SchedulerQueue {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        max_outstanding_per_tenant: usize,
        querier_forget_delay: Duration,
        limits: Arc<dyn Limits>,
        queue_length: GaugeVec,
        max_queue_length: Option<MaxQueueLengthGauge>,
        discarded_requests: CounterVec,
        enqueue_duration: Histogram,
        querier_inflight_requests_metric: Arc<SummaryVec>,
        reservation_metrics: Option<ReservationMetrics>,
    ) -> Result<Arc<Self>, String> {
        let queue = Queue::new(
            max_outstanding_per_tenant,
            querier_forget_delay,
            queue_length,
            max_queue_length,
            discarded_requests,
            enqueue_duration,
            reservation_metrics,
        )
        .map_err(|e| e.to_string())?;
        let query_component_utilization = Arc::new(QueryComponentUtilization::new(
            querier_inflight_requests_metric,
        )?);
        let inner = Arc::new_cyclic(|weak: &Weak<SchedulerQueueInner>| {
            let start = weak.clone();
            let run = weak.clone();
            let stop = weak.clone();
            let service = basic_service(
                Some(Box::new(move |ctx| {
                    let weak = start.clone();
                    Box::pin(async move {
                        let this = weak
                            .upgrade()
                            .ok_or_else(|| ServiceError::failure("scheduler queue dropped"))?;
                        this.subservices_watcher
                            .watch_service(&(Arc::new(this.queue.clone()) as Arc<dyn Service>));
                        mimir_common::services::start_and_await_running(ctx, &this.queue).await?;
                        Ok(())
                    })
                })),
                Some(Box::new(move |ctx| {
                    let weak = run.clone();
                    Box::pin(async move {
                        let this = weak
                            .upgrade()
                            .ok_or_else(|| ServiceError::failure("scheduler queue dropped"))?;
                        let mut ticker = tokio::time::interval(Duration::from_millis(250));
                        ticker.tick().await;
                        loop {
                            tokio::select! {
                                _ = ctx.canceled() => return Ok(()),
                                _ = ticker.tick() => {
                                    this.query_component_utilization.observe_inflight_requests();
                                }
                                failure = this.subservices_watcher.recv() => {
                                    let failure = failure
                                        .map(|f| f.to_string())
                                        .unwrap_or_else(|| "unknown subservice failure".to_string());
                                    return Err(ServiceError::failure(format!(
                                        "scheduler queue subservice failed: {failure}"
                                    )));
                                }
                            }
                        }
                    })
                })),
                Some(Box::new(move |_failure| {
                    let weak = stop.clone();
                    Box::pin(async move {
                        let this = weak
                            .upgrade()
                            .ok_or_else(|| ServiceError::failure("scheduler queue dropped"))?;
                        mimir_common::services::stop_and_await_terminated(
                            ServiceContext::background(),
                            &this.queue,
                        )
                        .await
                    })
                })),
            )
            .with_name("scheduler queue");
            let inner = SchedulerQueueInner {
                queue,
                query_component_utilization,
                limits,
                service: OnceLock::new(),
                subservices_watcher: Arc::new(FailureWatcher::new()),
            };
            let _ = inner.service.set(service);
            inner
        });
        Ok(Arc::new(Self { inner }))
    }

    pub fn service(&self) -> Arc<ManagedBasicService> {
        self.inner
            .service
            .get()
            .cloned()
            .unwrap_or_else(|| unreachable!("scheduler queue service not initialized"))
    }

    fn max_queriers(&self, user_id: &str) -> Result<i64, QueueError> {
        let tenant_ids = parse_tenant_ids(user_id).map_err(|e| QueueError::Other(e.to_string()))?;
        let mut result: Option<i64> = None;
        for tenant_id in tenant_ids {
            let value = self.inner.limits.max_queriers_per_user(&tenant_id);
            if value > 0 && result.is_none_or(|current| value < current) {
                result = Some(value);
            }
        }
        Ok(result.unwrap_or(0))
    }

    pub async fn enqueue(
        &self,
        req: SchedulerRequest,
        success_fn: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<(), QueueError> {
        let max_queriers = self.max_queriers(&req.user_id)?;
        let queue = self.inner.queue.clone();
        run_queue_op(move || {
            queue.submit_item_to_enqueue(
                req.user_id.clone(),
                Box::new(req.clone()),
                req.expected_query_component_name(),
                max_queriers,
                success_fn,
            )
        })
        .await
    }

    pub async fn enqueue_into_reservation(
        &self,
        key: ReservationKey,
        req: SchedulerRequest,
        now: SystemTime,
        success_fn: Option<Box<dyn FnOnce(Arc<Reservation>) + Send>>,
    ) -> Result<(), QueueError> {
        let max_queriers = self.max_queriers(&req.user_id)?;
        let queue = self.inner.queue.clone();
        run_queue_op(move || {
            queue.submit_item_into_reservation(
                key,
                req.user_id.clone(),
                Box::new(req.clone()),
                req.expected_query_component_name(),
                max_queriers,
                now,
                success_fn,
            )
        })
        .await
    }

    pub(crate) async fn enqueue_handoff(
        &self,
        scheduler: Weak<crate::scheduler::Scheduler>,
        req: SchedulerRequest,
        reservation_id: &str,
        success: impl FnOnce(Option<Arc<Reservation>>) + Send + 'static,
    ) -> Result<(), QueueError> {
        let max_queriers = self.max_queriers(&req.user_id)?;
        let queue = self.inner.queue.clone();
        let key = (!reservation_id.is_empty()).then(|| ReservationKey {
            owner: req.frontend_addr.clone(),
            id: reservation_id.to_owned(),
        });
        let tenant = req.user_id.clone();
        let dimension = req.expected_query_component_name();
        let admitted = Arc::new(AtomicBool::new(false));
        let item = Box::new(Handoff {
            request: Some(req),
            admitted: admitted.clone(),
            scheduler,
        });
        let success = move |reservation| {
            success(reservation);
            admitted.store(true, Ordering::Release);
        };
        run_queue_op(move || match key {
            Some(key) => queue.submit_item_into_reservation(
                key, tenant, item, dimension, max_queriers, SystemTime::now(),
                Some(Box::new(move |r| success(Some(r)))),
            ),
            None => queue.submit_item_to_enqueue(
                tenant, item, dimension, max_queriers, Some(Box::new(move || success(None))),
            ),
        }).await
    }

    pub async fn open_reservation(
        &self,
        key: ReservationKey,
        tenant_id: &str,
        root_query_id: &str,
        slots: usize,
        now: SystemTime,
    ) -> Result<(), QueueError> {
        if let Err(error) = parse_tenant_ids(tenant_id) {
            return Err(QueueError::Other(error.to_string()));
        }
        let tenant_id = tenant_id.to_string();
        let root_query_id = root_query_id.to_string();
        let queue = self.inner.queue.clone();
        run_queue_op(move || {
            queue.submit_open_reservation(key, tenant_id, root_query_id, slots, now)
        })
        .await
    }

    pub async fn complete_reservation(
        &self,
        key: ReservationKey,
    ) -> Result<Option<mimir_common::queue::ClosedReservation>, QueueError> {
        let queue = self.inner.queue.clone();
        run_queue_op(move || queue.submit_complete_reservation(key)).await
    }

    pub async fn abort_reservation(
        &self,
        key: ReservationKey,
    ) -> Result<Option<mimir_common::queue::ClosedReservation>, QueueError> {
        let queue = self.inner.queue.clone();
        run_queue_op(move || queue.submit_abort_reservation(key)).await
    }

    pub(crate) async fn close_reservations_of_owner(
        &self,
        owner: &str,
        admission: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<Vec<mimir_common::queue::ClosedReservation>, QueueError> {
        let owner = owner.to_string();
        let queue = self.inner.queue.clone();
        run_queue_op(move || {
            // Keep INIT ordered after the queue operation even if the disconnect task is dropped.
            let _admission = admission;
            queue.submit_close_reservations_of_owner(owner)
        }).await
    }

    pub async fn reap_reservations(
        &self,
        now: SystemTime,
        timeout: Duration,
    ) -> Result<Vec<mimir_common::queue::ClosedReservation>, QueueError> {
        let queue = self.inner.queue.clone();
        run_queue_op(move || queue.submit_reap_reservations(now, timeout)).await
    }

    pub async fn await_register_querier_worker_conn(
        &self,
        conn: ConsumerWorkerConn,
    ) -> Result<ConsumerWorkerConn, QueueError> {
        self.inner
            .queue
            .await_register_consumer_worker_conn(conn)
            .await
    }

    pub fn submit_unregister_querier_worker_conn(&self, conn: ConsumerWorkerConn) {
        self.inner
            .queue
            .submit_unregister_consumer_worker_conn(conn);
    }

    pub async fn await_request_for_querier(
        &self,
        req: ConsumerWorkerDequeueRequest,
    ) -> (
        Option<mimir_common::queue::queue::Item>,
        TenantIndex,
        Result<(), QueueError>,
    ) {
        let (item, idx, result) = self.inner.queue.await_item_for_consumer(req).await;
        let item = item.and_then(|item| match item.downcast::<Handoff>() {
            Ok(mut handoff) => handoff.request.take().map(|req| Box::new(req) as mimir_common::queue::queue::Item),
            Err(item) => Some(item),
        });
        (item, idx, result)
    }

    pub fn submit_notify_querier_shutdown(&self, querier_id: impl Into<String>) {
        self.inner.queue.submit_notify_consumer_shutdown(querier_id);
    }

    pub fn get_connected_querier_workers_metric(&self) -> f64 {
        self.inner.queue.get_connected_consumer_workers_metric()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.queue.is_empty()
    }

    pub fn mark_request_sent(&self, req: &SchedulerRequest) {
        self.inner
            .query_component_utilization
            .mark_request_sent(Some(req));
    }

    pub fn mark_request_completed(&self, req: Option<&SchedulerRequest>) {
        self.inner
            .query_component_utilization
            .mark_request_completed(req);
    }

    pub fn query_component_utilization(&self) -> Arc<QueryComponentUtilization> {
        self.inner.query_component_utilization.clone()
    }
}

impl Service for SchedulerQueue {
    fn service_name(&self) -> String {
        self.service().service_name()
    }

    fn start_async(
        &self,
        parent_ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        let service = self.service();
        Box::pin(async move { service.start_async(parent_ctx).await })
    }

    fn await_running(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        let service = self.service();
        Box::pin(async move { service.await_running().await })
    }

    fn await_running_ctx(
        &self,
        ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        let service = self.service();
        Box::pin(async move { service.await_running_ctx(ctx).await })
    }

    fn stop_async(&self) {
        self.service().stop_async();
    }

    fn await_terminated(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        let service = self.service();
        Box::pin(async move { service.await_terminated().await })
    }

    fn await_terminated_ctx(
        &self,
        ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        let service = self.service();
        Box::pin(async move { service.await_terminated_ctx(ctx).await })
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service().failure_case()
    }

    fn state(&self) -> State {
        self.service().state()
    }

    fn add_listener(
        &self,
        listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        self.service().add_listener(listener)
    }
}

/// Registers a timer-based queue helper for tests.
#[allow(clippy::too_many_arguments)]
pub fn new_scheduler_queue(
    max_outstanding_per_tenant: usize,
    querier_forget_delay: Duration,
    limits: Arc<dyn Limits>,
    queue_length: GaugeVec,
    max_queue_length: Option<MaxQueueLengthGauge>,
    discarded_requests: CounterVec,
    enqueue_duration: Histogram,
    querier_inflight_requests_metric: Arc<SummaryVec>,
    reservation_metrics: Option<ReservationMetrics>,
) -> Result<Arc<SchedulerQueue>, String> {
    SchedulerQueue::new(
        max_outstanding_per_tenant,
        querier_forget_delay,
        limits,
        queue_length,
        max_queue_length,
        discarded_requests,
        enqueue_duration,
        querier_inflight_requests_metric,
        reservation_metrics,
    )
}
