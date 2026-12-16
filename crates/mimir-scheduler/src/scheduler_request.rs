//! Scheduler request bookkeeping.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler_request.go

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use mimir_common::queue::Reservation;
use mimir_common::rootqueryid;
use mimir_common::tracing::{
    self, ExportedSpan, SpanAttrValue, SpanAttribute, SpanEvent, TraceContext, TracingRuntime,
};
use mimir_proto::httpgrpcpb::HttpRequest;
use mimir_proto::schedulerpb::ProtobufRequest;
use parking_lot::Mutex;

pub const ERR_FRONTEND_DISCONNECTED: &str = "context canceled: frontend disconnected";
pub const ERR_ENQUEUEING_REQUEST_FAILED: &str = "context canceled: enqueuing request failed";

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RequestKey {
    pub frontend_addr: String,
    pub query_id: u64,
}

pub fn new_request_key(frontend_addr: String, query_id: u64) -> RequestKey {
    RequestKey {
        frontend_addr,
        query_id,
    }
}

/// Upstream Go name, kept for compatibility.
#[allow(non_snake_case)]
pub fn NewSchedulerRequestKey(frontend_addr: String, query_id: u64) -> RequestKey {
    new_request_key(frontend_addr, query_id)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CancelCause {
    FrontendDisconnected,
    EnqueuingFailed,
    Reason(String),
}

impl CancelCause {
    pub fn display(&self) -> String {
        match self {
            Self::FrontendDisconnected => ERR_FRONTEND_DISCONNECTED.to_string(),
            Self::EnqueuingFailed => ERR_ENQUEUEING_REQUEST_FAILED.to_string(),
            Self::Reason(reason) if reason.starts_with("context canceled:") => reason.clone(),
            Self::Reason(reason) => format!("context canceled: {reason}"),
        }
    }

    pub fn is_frontend_disconnected(&self) -> bool {
        matches!(self, Self::FrontendDisconnected)
    }
}

struct RequestContextInner {
    cancelled: AtomicBool,
    cause: Mutex<Option<CancelCause>>,
    notify: tokio::sync::Notify,
    parent: Option<Arc<RequestContextInner>>,
}

/// Cancellation context with Go's context.WithCancelCause semantics for the
/// pieces the scheduler uses: a cause and parent/child propagation.
#[derive(Clone)]
pub struct RequestContext {
    inner: Arc<RequestContextInner>,
}

impl RequestContext {
    pub fn new() -> Self {
        Self::with_parent(None)
    }

    fn with_parent(parent: Option<Arc<RequestContextInner>>) -> Self {
        Self {
            inner: Arc::new(RequestContextInner {
                cancelled: AtomicBool::new(false),
                cause: Mutex::new(None),
                notify: tokio::sync::Notify::new(),
                parent,
            }),
        }
    }

    pub fn child(&self) -> Self {
        Self::with_parent(Some(Arc::clone(&self.inner)))
    }

    fn cancel_with_cause(&self, cause: CancelCause) -> bool {
        if self.is_cancelled() {
            return false;
        }
        let mut guard = self.inner.cause.lock();
        if self.is_cancelled() {
            return false;
        }
        *guard = Some(cause);
        self.inner.cancelled.store(true, Ordering::Release);
        drop(guard);
        self.inner.notify.notify_waiters();
        true
    }

    pub fn cancel(&self, reason: impl Into<String>) {
        let reason = reason.into();
        let cause = if reason == ERR_FRONTEND_DISCONNECTED {
            CancelCause::FrontendDisconnected
        } else if reason == ERR_ENQUEUEING_REQUEST_FAILED {
            CancelCause::EnqueuingFailed
        } else {
            CancelCause::Reason(reason)
        };
        self.cancel_with_cause(cause);
    }

    pub(crate) fn cancel_request_complete(&self) {
        if Arc::strong_count(&self.inner) == 1 {
            return;
        }
        self.cancel("request complete");
    }

    pub fn cancel_frontend_disconnected(&self) {
        self.cancel_with_cause(CancelCause::FrontendDisconnected);
    }

    pub fn is_cancelled(&self) -> bool {
        let mut node = &self.inner;
        loop {
            if node.cancelled.load(Ordering::Acquire) {
                return true;
            }
            match &node.parent {
                Some(parent) => node = parent,
                None => return false,
            }
        }
    }

    pub fn err(&self) -> Option<String> {
        self.is_cancelled().then(|| "context canceled".to_string())
    }

    pub fn cause(&self) -> Option<CancelCause> {
        let mut node = &self.inner;
        loop {
            if node.cancelled.load(Ordering::Acquire) {
                return node.cause.lock().clone();
            }
            node = node.parent.as_ref()?;
        }
    }

    pub fn cause_string(&self) -> Option<String> {
        self.cause().map(|cause| cause.display())
    }

    pub async fn cancelled(&self) {
        loop {
            if self.is_cancelled() {
                return;
            }
            match &self.inner.parent {
                None => {
                    let own = self.inner.notify.notified();
                    tokio::pin!(own);
                    own.as_mut().enable();
                    if self.is_cancelled() {
                        return;
                    }
                    own.await;
                }
                Some(parent) if parent.parent.is_none() => {
                    let own = self.inner.notify.notified();
                    let parent_notified = parent.notify.notified();
                    tokio::pin!(own);
                    tokio::pin!(parent_notified);
                    own.as_mut().enable();
                    parent_notified.as_mut().enable();
                    if self.is_cancelled() {
                        return;
                    }
                    tokio::select! {
                        _ = &mut own => {}
                        _ = &mut parent_notified => {}
                    }
                }
                Some(_) => {
                    let mut waits = Vec::new();
                    let mut node = Some(&self.inner);
                    while let Some(n) = node {
                        let mut wait = Box::pin(n.notify.notified());
                        wait.as_mut().enable();
                        waits.push(wait);
                        node = n.parent.as_ref();
                    }
                    if self.is_cancelled() {
                        return;
                    }
                    futures::future::select_all(waits).await;
                }
            }
        }
    }
}

impl Default for RequestContext {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for RequestContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestContext")
            .field("cancelled", &self.is_cancelled())
            .field("cause", &self.cause())
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct QueueSpan {
    pub(crate) context: TraceContext,
    recording: Option<ExportedSpan>,
}

impl QueueSpan {
    pub(crate) fn start(
        runtime: &TracingRuntime,
        name: &str,
        parent: &TraceContext,
        attrs: impl FnOnce() -> Vec<SpanAttribute>,
    ) -> Self {
        let (context, parent_span_id) =
            tracing::start_server_span_context_with_runtime(runtime, parent, false);
        let recording = (context.sampled && runtime.exporter.is_some()).then(|| ExportedSpan {
            service_name: runtime.service_name.clone(),
            trace_id: context.trace_id,
            span_id: context.span_id,
            parent_span_id,
            name: name.to_owned(),
            kind: 1, // OTLP INTERNAL
            start_time_unix_nano: tracing::now_unix_nanos(),
            end_time_unix_nano: 0,
            attributes: attrs(),
            status_error: false,
        });
        Self { context, recording }
    }

    pub(crate) fn record_error(&mut self, message: &str, forward_send: bool) {
        let Some(span) = &mut self.recording else {
            return;
        };
        let now = tracing::now_unix_nanos();
        if forward_send {
            span.push_event(SpanEvent {
                name: "log".into(),
                time_unix_nano: now,
                attributes: vec![string_attr("msg", "sending query to querier failed")],
            });
            span.status_error = true;
        }
        span.push_event(SpanEvent {
            name: "exception".into(),
            time_unix_nano: now,
            attributes: vec![string_attr("exception.message", message)],
        });
    }

    pub(crate) fn end(mut self, runtime: &TracingRuntime) -> TraceContext {
        if let Some(mut span) = self.recording.take() {
            span.end_time_unix_nano = tracing::now_unix_nanos();
            tracing::export_span_with_runtime(runtime, span);
        }
        self.context
    }
}

pub(crate) fn string_attr(key: &str, value: &str) -> SpanAttribute {
    SpanAttribute {
        key: key.to_owned(),
        value: SpanAttrValue::String(value.to_owned()),
    }
}

#[derive(Clone, Debug)]
pub struct SchedulerRequest {
    pub frontend_addr: String,
    pub user_id: String,
    pub query_id: u64,
    pub root_query_id: String,
    pub http_request: Option<HttpRequest>,
    pub protobuf_request: Option<ProtobufRequest>,
    pub stats_enabled: bool,
    pub additional_queue_dimensions: Vec<String>,

    pub enqueue_time: SystemTime,
    pub dispatched: Arc<AtomicBool>,
    pub ctx: RequestContext,
    pub queue_span: Arc<Mutex<Option<QueueSpan>>>,
    pub parent_span_context: mimir_common::tracing::TraceContext,

    /// Set when this request is a sub-request of a queue reservation. Shared by
    /// clones because the queue and the pending-request map hold separate values.
    pub reservation: Arc<Mutex<Option<Arc<Reservation>>>>,
}

impl SchedulerRequest {
    pub fn key(&self) -> RequestKey {
        RequestKey {
            frontend_addr: self.frontend_addr.clone(),
            query_id: self.query_id,
        }
    }

    pub fn log_fields(&self) -> Vec<String> {
        request_log_fields(&self.user_id, self.query_id, &self.root_query_id)
    }

    pub fn expected_query_component_name(&self) -> String {
        self.additional_queue_dimensions
            .first()
            .cloned()
            .unwrap_or_else(|| mimir_common::queue::UnknownDimension.to_string())
    }

    pub(crate) fn expected_query_component_str(&self) -> &str {
        self.additional_queue_dimensions
            .first()
            .map(String::as_str)
            .unwrap_or(mimir_common::queue::UnknownDimension)
    }

    pub fn set_reservation(&self, reservation: Arc<Reservation>) {
        *self.reservation.lock() = Some(reservation);
    }

    pub fn reservation(&self) -> Option<Arc<Reservation>> {
        self.reservation.lock().clone()
    }

    pub fn finish_reserved_sub_request(&self) {
        if let Some(reservation) = self.reservation.lock().take() {
            reservation.item_finished(SystemTime::now());
        }
    }

    pub fn mark_dispatched(&self) {
        self.dispatched.store(true, Ordering::Release);
    }

    pub fn is_dispatched(&self) -> bool {
        self.dispatched.load(Ordering::Acquire)
    }
}

/// Per-request state shared between the queue item and the pending-request map.
pub(crate) struct RequestMeta {
    pub(crate) frontend_addr: Arc<str>,
    pub(crate) user_id: String,
    pub(crate) query_id: u64,
    pub(crate) root_query_id: String,
    pub(crate) stats_enabled: bool,
    pub(crate) additional_queue_dimensions: Vec<String>,
    pub(crate) enqueue_time: SystemTime,
    pub(crate) dispatched: AtomicBool,
    pub(crate) admitted: AtomicBool,
    pub(crate) ctx: RequestContext,
    pub(crate) queue_span: Mutex<Option<QueueSpan>>,
    pub(crate) parent_span_context: TraceContext,
    pub(crate) reservation: Mutex<Option<Arc<Reservation>>>,
    pub(crate) is_http: bool,
}

impl RequestMeta {
    pub(crate) fn expected_query_component_str(&self) -> &str {
        self.additional_queue_dimensions
            .first()
            .map(String::as_str)
            .unwrap_or(mimir_common::queue::UnknownDimension)
    }

    pub(crate) fn mark_dispatched(&self) {
        self.dispatched.store(true, Ordering::Release);
    }

    pub(crate) fn is_dispatched(&self) -> bool {
        self.dispatched.load(Ordering::Acquire)
    }

    pub(crate) fn set_reservation(&self, reservation: Arc<Reservation>) {
        *self.reservation.lock() = Some(reservation);
    }

    pub(crate) fn finish_reserved_sub_request(&self) {
        if let Some(reservation) = self.reservation.lock().take() {
            reservation.item_finished(SystemTime::now());
        }
    }

    pub(crate) fn to_scheduler_request(
        &self,
        http_request: Option<HttpRequest>,
        protobuf_request: Option<ProtobufRequest>,
    ) -> SchedulerRequest {
        SchedulerRequest {
            frontend_addr: self.frontend_addr.to_string(),
            user_id: self.user_id.clone(),
            query_id: self.query_id,
            root_query_id: self.root_query_id.clone(),
            http_request,
            protobuf_request,
            stats_enabled: self.stats_enabled,
            additional_queue_dimensions: self.additional_queue_dimensions.clone(),
            enqueue_time: self.enqueue_time,
            dispatched: Arc::new(AtomicBool::new(self.is_dispatched())),
            ctx: self.ctx.clone(),
            queue_span: Arc::new(Mutex::new(self.queue_span.lock().clone())),
            parent_span_context: self.parent_span_context.clone(),
            reservation: Arc::new(Mutex::new(self.reservation.lock().clone())),
        }
    }

    pub(crate) fn to_pending_scheduler_request(&self) -> SchedulerRequest {
        self.to_scheduler_request(
            self.is_http.then(Default::default),
            (!self.is_http).then(Default::default),
        )
    }
}

pub fn request_log_fields(user_id: &str, query_id: u64, root_query_id: &str) -> Vec<String> {
    let mut fields = vec![
        "user".to_string(),
        user_id.to_string(),
        "query_id".to_string(),
        query_id.to_string(),
    ];
    if !root_query_id.is_empty() {
        fields.push(rootqueryid::FIELD_NAME.to_string());
        fields.push(root_query_id.to_string());
    }
    fields
}
