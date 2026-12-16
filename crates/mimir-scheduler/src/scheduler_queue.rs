//! Scheduler-specific wrapper around the generic request queue.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler_queue.go

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime};

use hashbrown::HashMap;
use mimir_common::queue::consumer_connections::{
    ConsumerWorkerDequeueRequest, ConsumerWorkerDequeueResponse,
};
use mimir_common::queue::queue_broker::TenantItem;
use mimir_common::queue::reservation::ReservationHeap;
use mimir_common::queue::{
    ClosedReservation, ConsumerWorkerConn, Item, MaxQueueLengthGauge, QueueBroker, QueueError,
    Reservation, ReservationKey, ReservationMetrics, ReservationOutcome, TenantIndex,
    FORGET_CHECK_PERIOD,
};
use mimir_common::services::{
    basic_service, ManagedBasicService, Service, ServiceContext, ServiceError, State,
};
use mimir_common::tenant::{parse_tenant_ids, trim_metadata, valid_tenant_id};
use mimir_proto::schedulerpb::frontend_to_scheduler::Payload;
use parking_lot::Mutex;
use prometheus::{Counter, CounterVec, Gauge, GaugeVec, Histogram};
use tokio::sync::{mpsc, Notify};
use tracing::{debug, error, info, warn};

use crate::query_component_utilization::QueryComponentUtilization;
use crate::scheduler_request::{RequestMeta, SchedulerRequest};
use crate::summary::SummaryVec;

pub(crate) struct QueuedItem {
    meta: Option<Arc<RequestMeta>>,
    payload: Option<Payload>,
    scheduler: Weak<crate::scheduler::Scheduler>,
}

impl QueuedItem {
    pub(crate) fn into_parts(mut self) -> (Arc<RequestMeta>, Option<Payload>) {
        let meta = self
            .meta
            .take()
            .unwrap_or_else(|| unreachable!("queued item always holds its request meta"));
        (meta, self.payload.take())
    }

    fn from_legacy(req: SchedulerRequest) -> Self {
        let payload = match (req.http_request, req.protobuf_request) {
            (Some(request), _) => Some(Payload::HttpRequest(request)),
            (None, Some(request)) => Some(Payload::ProtobufRequest(request)),
            (None, None) => None,
        };
        let is_http = matches!(payload, Some(Payload::HttpRequest(_)));
        let meta = RequestMeta {
            frontend_addr: Arc::from(req.frontend_addr.as_str()),
            user_id: req.user_id,
            query_id: req.query_id,
            root_query_id: req.root_query_id,
            stats_enabled: req.stats_enabled,
            additional_queue_dimensions: req.additional_queue_dimensions,
            enqueue_time: req.enqueue_time,
            dispatched: AtomicBool::new(req.dispatched.load(Ordering::Acquire)),
            admitted: AtomicBool::new(false),
            ctx: req.ctx,
            queue_span: Mutex::new(req.queue_span.lock().take()),
            parent_span_context: req.parent_span_context,
            reservation: Mutex::new(req.reservation.lock().clone()),
            is_http,
        };
        Self {
            meta: Some(Arc::new(meta)),
            payload,
            scheduler: Weak::new(),
        }
    }

    pub(crate) fn into_scheduler_request(self) -> SchedulerRequest {
        let (meta, payload) = self.into_parts();
        let (http_request, protobuf_request) = match payload {
            Some(Payload::HttpRequest(request)) => (Some(request), None),
            Some(Payload::ProtobufRequest(request)) => (None, Some(request)),
            None => (None, None),
        };
        meta.to_scheduler_request(http_request, protobuf_request)
    }
}

impl Drop for QueuedItem {
    /// A dispatcher's successful channel send need not mean the worker loop actually
    /// received the item: the stream may have closed with its reply still buffered.
    fn drop(&mut self) {
        let Some(meta) = self.meta.take() else {
            return;
        };
        if !meta.admitted.load(Ordering::Acquire) {
            return;
        }
        if let Some(scheduler) = self.scheduler.upgrade() {
            // No queue lock or receiver destructor waits for frontend I/O.
            tokio::spawn(async move { scheduler.fail_abandoned_handoff(meta).await });
        }
    }
}

pub(crate) enum DequeueError {
    Queue(QueueError),
    WrongItemType,
}

pub trait Limits: Send + Sync {
    fn max_queriers_per_user(&self, user: &str) -> i64;
}

struct StopCompleted {
    done: AtomicBool,
    notify: Notify,
}

impl StopCompleted {
    fn new() -> Self {
        Self {
            done: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn complete(&self) {
        self.done.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn is_done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }

    async fn wait(&self) {
        loop {
            if self.is_done() {
                return;
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_done() {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Default)]
struct CachedTenantMetrics {
    queue_length: Option<Gauge>,
    discarded_requests: Option<Counter>,
}

fn cached_queue_length<'a>(
    cache: &'a mut HashMap<String, CachedTenantMetrics>,
    vec: &GaugeVec,
    tenant_id: &str,
) -> &'a Gauge {
    cache
        .entry_ref(tenant_id)
        .or_default()
        .queue_length
        .get_or_insert_with(|| vec.with_label_values(&[tenant_id]))
}

fn cached_discarded_requests<'a>(
    cache: &'a mut HashMap<String, CachedTenantMetrics>,
    vec: &CounterVec,
    tenant_id: &str,
) -> &'a Counter {
    cache
        .entry_ref(tenant_id)
        .or_default()
        .discarded_requests
        .get_or_insert_with(|| vec.with_label_values(&[tenant_id]))
}

struct SchedulerQueueState {
    queue_broker: QueueBroker,
    reservations: HashMap<ReservationKey, Arc<Reservation>>,
    reservations_by_owner: HashMap<String, HashMap<ReservationKey, Arc<Reservation>>>,
    reservation_heap: ReservationHeap,
    waiting_dequeue_requests: VecDeque<ConsumerWorkerDequeueRequest>,
    tenant_metrics: HashMap<String, CachedTenantMetrics>,
    is_stopping: bool,
    stopped: bool,
}

enum Direct {
    Item(Item, TenantIndex),
    Error(QueueError),
    Miss,
}

fn context_canceled() -> QueueError {
    QueueError::Other("context canceled".to_string())
}

pub(crate) struct SchedulerQueueInner {
    state: Mutex<SchedulerQueueState>,
    connected_consumer_workers: AtomicI64,
    open_reservations_count: AtomicUsize,
    stop_completed: StopCompleted,
    queue_length: GaugeVec,
    discarded_requests: CounterVec,
    enqueue_duration: Histogram,
    max_queue_length: Option<MaxQueueLengthGauge>,
    reservation_metrics: ReservationMetrics,
    pub(crate) query_component_utilization: Arc<QueryComponentUtilization>,
    limits: Arc<dyn Limits>,
    service: OnceLock<Arc<ManagedBasicService>>,
}

impl SchedulerQueueInner {
    fn max_queriers(&self, user_id: &str) -> Result<i64, QueueError> {
        if !user_id.contains('|') {
            let tenant_id = trim_metadata(user_id);
            valid_tenant_id(tenant_id).map_err(|e| QueueError::Other(e.to_string()))?;
            let value = self.limits.max_queriers_per_user(tenant_id);
            return Ok(value.max(0));
        }
        let tenant_ids = parse_tenant_ids(user_id).map_err(|e| QueueError::Other(e.to_string()))?;
        let mut result: Option<i64> = None;
        for tenant_id in tenant_ids {
            let value = self.limits.max_queriers_per_user(&tenant_id);
            if value > 0 && result.is_none_or(|current| value < current) {
                result = Some(value);
            }
        }
        Ok(result.unwrap_or(0))
    }

    fn update_idle_slots(&self, state: &SchedulerQueueState, tenant_id: &str) {
        let slots = state
            .queue_broker
            .idle_slots_by_tenant
            .get(tenant_id)
            .copied()
            .unwrap_or(0);
        self.reservation_metrics.idle_slots.set(tenant_id, slots);
    }

    fn open_reservation_locked(
        &self,
        state: &mut SchedulerQueueState,
        key: ReservationKey,
        tenant_id: &str,
        root_query_id: &str,
        slots: usize,
        now: SystemTime,
    ) -> Result<(), QueueError> {
        if state.reservations.contains_key(&key) {
            return Err(QueueError::ReservationExists);
        }
        if slots == 0 {
            return Err(QueueError::InvalidReservationSlots);
        }
        if let Err(error) = state.queue_broker.reserve_for_tenant(tenant_id, slots) {
            if matches!(error, QueueError::ReservationRejected(_)) {
                self.reservation_metrics
                    .rejected
                    .with_label_values(&[tenant_id])
                    .inc();
            }
            return Err(error);
        }
        let reservation = Arc::new(Reservation::new(
            key,
            tenant_id.to_string(),
            root_query_id.to_string(),
            slots,
            now,
        ));
        state
            .reservations
            .insert(reservation.key.clone(), reservation.clone());
        state
            .reservations_by_owner
            .entry(reservation.key.owner.clone())
            .or_default()
            .insert(reservation.key.clone(), reservation.clone());
        state.reservation_heap.push(reservation);
        self.open_reservations_count.fetch_add(1, Ordering::AcqRel);
        self.reservation_metrics.slots.observe(slots as f64);
        self.update_idle_slots(state, tenant_id);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_locked(
        &self,
        state: &mut SchedulerQueueState,
        tenant_id: &str,
        dimension: &str,
        item: Item,
        max_consumers: i64,
        reservation: Option<Arc<Reservation>>,
        now: SystemTime,
        success: impl FnOnce(Option<Arc<Reservation>>),
    ) -> Result<(), QueueError> {
        let tenant_item = TenantItem::new(
            tenant_id.to_owned(),
            dimension.to_owned(),
            item,
            reservation.clone(),
        );
        let result = match &reservation {
            Some(_) => state
                .queue_broker
                .enqueue_reserved_item_back(tenant_item, max_consumers as usize),
            None => state
                .queue_broker
                .enqueue_item_back(tenant_item, max_consumers as usize)
                .map(|_| false),
        };
        match result {
            Ok(leaked) => {
                if leaked {
                    warn!(
                        tenant = %tenant_id,
                        "reserved enqueue found no idle slot for the tenant; this is a bug"
                    );
                }
            }
            Err(error) => {
                if error.is_too_many_requests() {
                    cached_discarded_requests(
                        &mut state.tenant_metrics,
                        &self.discarded_requests,
                        tenant_id,
                    )
                    .inc();
                }
                return Err(error);
            }
        }
        if let Some(reservation) = &reservation {
            reservation.add_inserted();
            reservation.add_queued();
            reservation.inflight.fetch_add(1, Ordering::AcqRel);
            reservation.store_last_activity(now);
            self.update_idle_slots(state, &reservation.tenant_id);
        }
        success(reservation);
        cached_queue_length(&mut state.tenant_metrics, &self.queue_length, tenant_id).inc();
        if let Some(max_queue_length) = &self.max_queue_length {
            max_queue_length.inc(tenant_id);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_op(
        &self,
        tenant_id: &str,
        dimension: &str,
        item: Item,
        max_consumers: i64,
        reservation_key: Option<&ReservationKey>,
        now: SystemTime,
        success: impl FnOnce(Option<Arc<Reservation>>),
    ) -> Result<(), QueueError> {
        let start = Instant::now();
        let result = {
            let mut state = self.state.lock();
            if state.stopped {
                Err(QueueError::Stopped)
            } else {
                let reservation = match reservation_key {
                    None => Ok(None),
                    Some(key) => match state.reservations.get(key).cloned() {
                        None => Err(QueueError::ReservationNotFound),
                        Some(reservation) if reservation.tenant_id != tenant_id => {
                            Err(QueueError::ReservationOtherTenant)
                        }
                        Some(reservation) if reservation.queued() >= reservation.slots => {
                            Err(QueueError::ReservationNoIdleSlot)
                        }
                        Some(reservation) => Ok(Some(reservation)),
                    },
                };
                let result = reservation.and_then(|reservation| {
                    self.enqueue_locked(
                        &mut state,
                        tenant_id,
                        dimension,
                        item,
                        max_consumers,
                        reservation,
                        now,
                        success,
                    )
                });
                if result.is_ok() {
                    self.dispatch_waiting_all(&mut state);
                }
                result
            }
        };
        self.enqueue_duration.observe(start.elapsed().as_secs_f64());
        result
    }

    fn close_reservation(
        &self,
        state: &mut SchedulerQueueState,
        reservation: Arc<Reservation>,
        outcome: ReservationOutcome,
    ) -> ClosedReservation {
        let released = reservation.slots.saturating_sub(reservation.queued());
        let leaked = state
            .queue_broker
            .release_for_tenant(&reservation.tenant_id, released);
        if leaked > 0 {
            warn!(
                tenant = %reservation.tenant_id,
                leaked,
                "reservation release exceeded the idle slots; this is a bug"
            );
        }
        reservation.set_closed(true);
        state.reservations.remove(&reservation.key);
        if let Some(owned) = state.reservations_by_owner.get_mut(&reservation.key.owner) {
            owned.remove(&reservation.key);
            if owned.is_empty() {
                state.reservations_by_owner.remove(&reservation.key.owner);
            }
        }
        state.reservation_heap.remove(reservation.heap_index());
        self.open_reservations_count.fetch_sub(1, Ordering::AcqRel);
        self.update_idle_slots(state, &reservation.tenant_id);
        ClosedReservation {
            id: reservation.key.id.clone(),
            tenant_id: reservation.tenant_id.clone(),
            root_query_id: reservation.root_query_id.clone(),
            inserted: reservation.inserted(),
            released,
            outcome,
        }
    }

    fn reap_locked(
        &self,
        state: &mut SchedulerQueueState,
        now: SystemTime,
        timeout: Duration,
    ) -> Vec<ClosedReservation> {
        let mut closed = Vec::new();
        while let Some(reservation) = state.reservation_heap.peek() {
            if reservation.next_check() > now {
                break;
            }
            if reservation.inflight.load(Ordering::Acquire) > 0 {
                let half = timeout / 2;
                let spread = if half.is_zero() {
                    Duration::ZERO
                } else {
                    Duration::from_nanos(rand::random::<u64>() % (half.as_nanos() as u64 + 1))
                };
                reservation.set_next_check(now + timeout - spread);
            } else {
                let idle_for = reservation
                    .last_activity_after_open
                    .load(Ordering::Acquire)
                    .max(0) as u64;
                let idle_until = reservation.opened + Duration::from_nanos(idle_for) + timeout;
                if idle_until > now {
                    reservation.set_next_check(idle_until);
                } else {
                    closed.push(self.close_reservation(
                        state,
                        reservation,
                        ReservationOutcome::TimedOut,
                    ));
                    continue;
                }
            }
            state.reservation_heap.fix_root();
        }
        closed
    }

    fn close_one(
        &self,
        key: &ReservationKey,
        outcome: ReservationOutcome,
    ) -> Result<Option<ClosedReservation>, QueueError> {
        let mut state = self.state.lock();
        if state.stopped {
            return Err(QueueError::Stopped);
        }
        let Some(reservation) = state.reservations.get(key).cloned() else {
            return Ok(None);
        };
        Ok(Some(self.close_reservation(
            &mut state,
            reservation,
            outcome,
        )))
    }

    fn after_dequeue(
        &self,
        state: &mut SchedulerQueueState,
        tenant_id: &str,
        reservation: Option<&Arc<Reservation>>,
    ) {
        if let Some(reservation) = reservation {
            reservation.sub_queued();
            if !reservation.closed() {
                state
                    .queue_broker
                    .return_slot_for_tenant(&reservation.tenant_id);
                self.update_idle_slots(state, &reservation.tenant_id);
            }
        }
        cached_queue_length(&mut state.tenant_metrics, &self.queue_length, tenant_id).dec();
        if let Some(max_queue_length) = &self.max_queue_length {
            max_queue_length.dec(tenant_id);
        }
    }

    fn try_dequeue_direct(
        &self,
        state: &mut SchedulerQueueState,
        req: &ConsumerWorkerDequeueRequest,
    ) -> Direct {
        let (dequeued, _tenant, index, result) = state.queue_broker.dequeue_item_for_consumer(req);
        if let Err(error) = result {
            return Direct::Error(error);
        }
        let Some(dequeued) = dequeued else {
            return Direct::Miss;
        };
        let TenantItem {
            tenant_id,
            item,
            reservation,
            ..
        } = dequeued;
        self.after_dequeue(state, &tenant_id, reservation.as_ref());
        if state.is_stopping {
            self.maybe_complete_stop(state);
        }
        Direct::Item(item, TenantIndex { last: index })
    }

    fn dispatch_one(
        &self,
        state: &mut SchedulerQueueState,
        req: &ConsumerWorkerDequeueRequest,
    ) -> bool {
        let (dequeued, tenant, index, result) = state.queue_broker.dequeue_item_for_consumer(req);
        if let Err(error) = result {
            let _ = req.send_error(error);
            return true;
        }
        let Some(dequeued) = dequeued else {
            return false;
        };
        let max_consumers = tenant.as_ref().map_or(0, |tenant| tenant.max_consumers);
        let TenantItem {
            tenant_id,
            queue_dimension,
            item,
            reservation,
        } = dequeued;
        let response = ConsumerWorkerDequeueResponse {
            item: Some(item),
            last_tenant_index: TenantIndex { last: index },
            err: None,
        };
        if let Err(response) = req.try_send_response(response) {
            let item = TenantItem {
                tenant_id: tenant_id.clone(),
                queue_dimension,
                item: response.item.unwrap_or_else(|| Box::new(())),
                reservation,
            };
            if let Err(error) = state.queue_broker.enqueue_item_front(item, max_consumers) {
                error!(
                    tenant = %tenant_id,
                    consumer = %req.conn.consumer_id,
                    error = %error,
                    "failed to re-enqueue query request after dequeue"
                );
            }
            return true;
        }
        self.after_dequeue(state, &tenant_id, reservation.as_ref());
        true
    }

    fn dispatch_waiting_all(&self, state: &mut SchedulerQueueState) {
        if state.waiting_dequeue_requests.is_empty() {
            return;
        }
        let mut waiting = std::mem::take(&mut state.waiting_dequeue_requests);
        let mut index = 0;
        while index < waiting.len() && !state.queue_broker.is_empty() {
            if self.dispatch_one(state, &waiting[index]) {
                waiting.remove(index);
            } else {
                index += 1;
            }
        }
        state.waiting_dequeue_requests = waiting;
        if state.is_stopping {
            self.maybe_complete_stop(state);
        }
    }

    fn maybe_complete_stop(&self, state: &mut SchedulerQueueState) {
        if !state.is_stopping || state.stopped || state.queue_broker.item_count() != 0 {
            return;
        }
        if self.connected_consumer_workers.load(Ordering::Acquire) == 0 {
            info!(
                "queue stop completed: query queue is empty and all workers have been disconnected"
            );
        } else {
            while let Some(waiting) = state.waiting_dequeue_requests.pop_front() {
                let _ = waiting.send_error(QueueError::Stopped);
                debug!(
                    consumer_id = %waiting.conn.consumer_id,
                    worker_id = waiting.conn.worker_id(),
                    "cancelled dequeue request"
                );
            }
            info!("queue stop completed: all query dequeue requests closed");
        }
        state.stopped = true;
        self.stop_completed.complete();
    }

    async fn await_dequeue(
        &self,
        probe: &ConsumerWorkerDequeueRequest,
        rx: &mut mpsc::UnboundedReceiver<ConsumerWorkerDequeueResponse>,
    ) -> Result<(Item, TenantIndex), QueueError> {
        if probe.conn.ctx.is_canceled() {
            return Err(context_canceled());
        }
        {
            let mut state = self.state.lock();
            if state.stopped {
                return Err(QueueError::Stopped);
            }
            match self.try_dequeue_direct(&mut state, probe) {
                Direct::Item(item, index) => return Ok((item, index)),
                Direct::Error(error) => return Err(error),
                Direct::Miss => {}
            }
            if state.is_stopping && state.queue_broker.item_count() == 0 {
                self.maybe_complete_stop(&mut state);
                return Err(QueueError::Stopped);
            }
            state
                .waiting_dequeue_requests
                .push_back(probe.clone_for_dispatch());
        }
        tokio::select! {
            biased;
            response = rx.recv() => match response {
                Some(ConsumerWorkerDequeueResponse { err: Some(error), .. }) => Err(error),
                Some(ConsumerWorkerDequeueResponse { item: Some(item), last_tenant_index, .. }) => {
                    Ok((item, last_tenant_index))
                }
                Some(_) => Err(QueueError::Other("empty dequeue response".to_string())),
                None => Err(QueueError::Stopped),
            },
            _ = probe.conn.ctx.canceled() => Err(context_canceled()),
            _ = self.stop_completed.wait() => Err(QueueError::Stopped),
        }
    }

    fn forget_disconnected_consumers(&self) {
        let mut state = self.state.lock();
        if state.stopped {
            return;
        }
        if state
            .queue_broker
            .forget_disconnected_consumers(Instant::now())
        {
            self.dispatch_waiting_all(&mut state);
        }
    }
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
        let query_component_utilization = Arc::new(QueryComponentUtilization::new(
            querier_inflight_requests_metric,
        )?);
        let reservation_metrics =
            reservation_metrics.unwrap_or_else(ReservationMetrics::unregistered);
        let inner = Arc::new_cyclic(|weak: &Weak<SchedulerQueueInner>| {
            let run = weak.clone();
            let stop = weak.clone();
            let service = basic_service(
                None,
                Some(Box::new(move |ctx| {
                    let weak = run.clone();
                    Box::pin(async move {
                        let this = weak
                            .upgrade()
                            .ok_or_else(|| ServiceError::failure("scheduler queue dropped"))?;
                        let mut observe = tokio::time::interval(Duration::from_millis(250));
                        observe.tick().await;
                        let mut forget = tokio::time::interval(FORGET_CHECK_PERIOD);
                        forget.tick().await;
                        loop {
                            tokio::select! {
                                _ = ctx.canceled() => return Ok(()),
                                _ = observe.tick() => {
                                    this.query_component_utilization.observe_inflight_requests();
                                }
                                _ = forget.tick() => this.forget_disconnected_consumers(),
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
                        {
                            let mut state = this.state.lock();
                            state.is_stopping = true;
                            this.maybe_complete_stop(&mut state);
                        }
                        this.stop_completed.wait().await;
                        Ok(())
                    })
                })),
            )
            .with_name("scheduler queue");
            let inner = SchedulerQueueInner {
                state: Mutex::new(SchedulerQueueState {
                    queue_broker: QueueBroker::new(
                        max_outstanding_per_tenant,
                        querier_forget_delay,
                    ),
                    reservations: HashMap::new(),
                    reservations_by_owner: HashMap::new(),
                    reservation_heap: ReservationHeap::default(),
                    waiting_dequeue_requests: VecDeque::new(),
                    tenant_metrics: HashMap::new(),
                    is_stopping: false,
                    stopped: false,
                }),
                connected_consumer_workers: AtomicI64::new(0),
                open_reservations_count: AtomicUsize::new(0),
                stop_completed: StopCompleted::new(),
                queue_length,
                discarded_requests,
                enqueue_duration,
                max_queue_length,
                reservation_metrics,
                query_component_utilization,
                limits,
                service: OnceLock::new(),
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

    pub(crate) fn invalidate_tenant_metrics(&self, tenant_id: &str) {
        self.inner.state.lock().tenant_metrics.remove(tenant_id);
    }

    pub async fn enqueue(
        &self,
        req: SchedulerRequest,
        success_fn: Option<Box<dyn FnOnce() + Send>>,
    ) -> Result<(), QueueError> {
        let max_queriers = self.inner.max_queriers(&req.user_id)?;
        let tenant = req.user_id.clone();
        let dimension = req.expected_query_component_str().to_owned();
        self.inner.enqueue_op(
            &tenant,
            &dimension,
            Box::new(req),
            max_queriers,
            None,
            SystemTime::now(),
            |_| {
                if let Some(success) = success_fn {
                    success();
                }
            },
        )
    }

    pub async fn enqueue_into_reservation(
        &self,
        key: ReservationKey,
        req: SchedulerRequest,
        now: SystemTime,
        success_fn: Option<Box<dyn FnOnce(Arc<Reservation>) + Send>>,
    ) -> Result<(), QueueError> {
        let max_queriers = self.inner.max_queriers(&req.user_id)?;
        let tenant = req.user_id.clone();
        let dimension = req.expected_query_component_str().to_owned();
        self.inner.enqueue_op(
            &tenant,
            &dimension,
            Box::new(req),
            max_queriers,
            Some(&key),
            now,
            |reservation| {
                if let (Some(success), Some(reservation)) = (success_fn, reservation) {
                    success(reservation);
                }
            },
        )
    }

    pub(crate) fn enqueue_handoff_meta(
        &self,
        scheduler: Weak<crate::scheduler::Scheduler>,
        meta: &Arc<RequestMeta>,
        payload: Payload,
        reservation_id: &str,
        success: impl FnOnce(Option<Arc<Reservation>>),
    ) -> Result<(), QueueError> {
        let max_queriers = self.inner.max_queriers(&meta.user_id)?;
        let key = (!reservation_id.is_empty()).then(|| ReservationKey {
            owner: meta.frontend_addr.to_string(),
            id: reservation_id.to_owned(),
        });
        let item = Box::new(QueuedItem {
            meta: Some(Arc::clone(meta)),
            payload: Some(payload),
            scheduler,
        });
        self.inner.enqueue_op(
            &meta.user_id,
            meta.expected_query_component_str(),
            item,
            max_queriers,
            key.as_ref(),
            meta.enqueue_time,
            |reservation| {
                success(reservation);
                meta.admitted.store(true, Ordering::Release);
            },
        )
    }

    pub async fn open_reservation(
        &self,
        key: ReservationKey,
        tenant_id: &str,
        root_query_id: &str,
        slots: usize,
        now: SystemTime,
    ) -> Result<(), QueueError> {
        if !tenant_id.contains('|') {
            if let Err(error) = valid_tenant_id(trim_metadata(tenant_id)) {
                return Err(QueueError::Other(error.to_string()));
            }
        } else if let Err(error) = parse_tenant_ids(tenant_id) {
            return Err(QueueError::Other(error.to_string()));
        }
        let mut state = self.inner.state.lock();
        if state.stopped {
            return Err(QueueError::Stopped);
        }
        self.inner
            .open_reservation_locked(&mut state, key, tenant_id, root_query_id, slots, now)
    }

    pub async fn complete_reservation(
        &self,
        key: ReservationKey,
    ) -> Result<Option<ClosedReservation>, QueueError> {
        self.inner.close_one(&key, ReservationOutcome::Completed)
    }

    pub async fn abort_reservation(
        &self,
        key: ReservationKey,
    ) -> Result<Option<ClosedReservation>, QueueError> {
        self.inner.close_one(&key, ReservationOutcome::Aborted)
    }

    pub(crate) async fn close_reservations_of_owner(
        &self,
        owner: &str,
        admission: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<Vec<ClosedReservation>, QueueError> {
        let _admission = admission;
        let mut state = self.inner.state.lock();
        if state.stopped {
            return Err(QueueError::Stopped);
        }
        let reservations: Vec<_> = state
            .reservations_by_owner
            .get(owner)
            .map(|owned| owned.values().cloned().collect())
            .unwrap_or_default();
        Ok(reservations
            .into_iter()
            .map(|reservation| {
                self.inner.close_reservation(
                    &mut state,
                    reservation,
                    ReservationOutcome::OwnerDisconnected,
                )
            })
            .collect())
    }

    pub async fn reap_reservations(
        &self,
        now: SystemTime,
        timeout: Duration,
    ) -> Result<Vec<ClosedReservation>, QueueError> {
        if timeout == Duration::ZERO {
            return Err(QueueError::InvalidReservationTimeout);
        }
        if self.inner.open_reservations_count.load(Ordering::Acquire) == 0
            && !self.inner.stop_completed.is_done()
        {
            return Ok(Vec::new());
        }
        let mut state = self.inner.state.lock();
        if state.stopped {
            return Err(QueueError::Stopped);
        }
        Ok(self.inner.reap_locked(&mut state, now, timeout))
    }

    pub async fn await_register_querier_worker_conn(
        &self,
        mut conn: ConsumerWorkerConn,
    ) -> Result<ConsumerWorkerConn, QueueError> {
        let mut state = self.inner.state.lock();
        if state.stopped {
            return Err(QueueError::Stopped);
        }
        if conn.ctx.is_canceled() {
            return Err(context_canceled());
        }
        self.inner
            .connected_consumer_workers
            .fetch_add(1, Ordering::AcqRel);
        if state.queue_broker.add_consumer_worker_conn(&mut conn) {
            self.inner.dispatch_waiting_all(&mut state);
        }
        Ok(conn)
    }

    pub fn submit_unregister_querier_worker_conn(&self, mut conn: ConsumerWorkerConn) {
        let mut state = self.inner.state.lock();
        if state.stopped {
            return;
        }
        self.inner
            .connected_consumer_workers
            .fetch_sub(1, Ordering::AcqRel);
        if state
            .queue_broker
            .remove_consumer_worker_conn(&mut conn, Instant::now())
        {
            self.inner.dispatch_waiting_all(&mut state);
        }
        self.inner.maybe_complete_stop(&mut state);
    }

    pub async fn await_request_for_querier(
        &self,
        mut req: ConsumerWorkerDequeueRequest,
    ) -> (
        Option<mimir_common::queue::queue::Item>,
        TenantIndex,
        Result<(), QueueError>,
    ) {
        let last_tenant_index = req.last_tenant_index;
        let Some(mut rx) = req.take_receiver() else {
            return (
                None,
                last_tenant_index,
                Err(QueueError::Other(
                    "dequeue response receiver already taken".to_string(),
                )),
            );
        };
        match self.inner.await_dequeue(&req, &mut rx).await {
            Ok((item, index)) => {
                let item = match item.downcast::<QueuedItem>() {
                    Ok(queued) => Box::new(queued.into_scheduler_request()) as Item,
                    Err(item) => item,
                };
                (Some(item), index, Ok(()))
            }
            Err(error) => (None, last_tenant_index, Err(error)),
        }
    }

    pub(crate) async fn await_request_for_querier_fast(
        &self,
        probe: &mut ConsumerWorkerDequeueRequest,
        rx: &mut mpsc::UnboundedReceiver<ConsumerWorkerDequeueResponse>,
        last_tenant_idx: TenantIndex,
    ) -> Result<(QueuedItem, TenantIndex), DequeueError> {
        probe.last_tenant_index = last_tenant_idx;
        let (item, index) = self
            .inner
            .await_dequeue(probe, rx)
            .await
            .map_err(DequeueError::Queue)?;
        match item.downcast::<QueuedItem>() {
            Ok(queued) => Ok((*queued, index)),
            Err(item) => match item.downcast::<SchedulerRequest>() {
                Ok(req) => Ok((QueuedItem::from_legacy(*req), index)),
                Err(_) => Err(DequeueError::WrongItemType),
            },
        }
    }

    pub fn submit_notify_querier_shutdown(&self, querier_id: impl Into<String>) {
        let querier_id = querier_id.into();
        let mut state = self.inner.state.lock();
        if state.stopped {
            return;
        }
        if state.queue_broker.notify_consumer_shutdown(&querier_id) {
            self.inner.dispatch_waiting_all(&mut state);
        }
    }

    pub fn get_connected_querier_workers_metric(&self) -> f64 {
        self.inner
            .connected_consumer_workers
            .load(Ordering::Acquire) as f64
    }

    pub fn is_empty(&self) -> bool {
        self.inner.state.lock().queue_broker.is_empty()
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
