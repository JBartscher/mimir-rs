//! Scheduler request bookkeeping.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler_request.go

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::SystemTime;

use mimir_common::queue::Reservation;
use mimir_common::rootqueryid;
use mimir_common::tracing::{self, ExportedSpan, SpanAttrValue, SpanAttribute, SpanEvent, TraceContext, TracingRuntime};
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
    children: Mutex<Vec<Weak<RequestContextInner>>>,
}

/// Cancellation context with Go's context.WithCancelCause semantics for the
/// pieces the scheduler uses: a cause and parent/child propagation.
#[derive(Clone)]
pub struct RequestContext {
    inner: Arc<RequestContextInner>,
}

impl RequestContext {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RequestContextInner {
                cancelled: AtomicBool::new(false),
                cause: Mutex::new(None),
                notify: tokio::sync::Notify::new(),
                children: Mutex::new(Vec::new()),
            }),
        }
    }

    pub fn child(&self) -> Self {
        let child = Self::new();
        if let Some(cause) = self.cause() {
            child.cancel_with_cause(cause);
            return child;
        }
        self.inner
            .children
            .lock()
            .push(Arc::downgrade(&child.inner));
        if let Some(cause) = self.cause() {
            child.cancel_with_cause(cause);
        }
        child
    }

    fn cancel_with_cause(&self, cause: CancelCause) -> bool {
        if self.inner.cancelled.swap(true, Ordering::AcqRel) {
            return false;
        }
        *self.inner.cause.lock() = Some(cause.clone());
        self.inner.notify.notify_waiters();
        let children: Vec<_> = self
            .inner
            .children
            .lock()
            .drain(..)
            .filter_map(|child| child.upgrade())
            .collect();
        for child in children {
            let child = Self { inner: child };
            child.cancel_with_cause(cause.clone());
        }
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

    pub fn cancel_frontend_disconnected(&self) {
        self.cancel_with_cause(CancelCause::FrontendDisconnected);
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    pub fn err(&self) -> Option<String> {
        self.is_cancelled().then(|| "context canceled".to_string())
    }

    pub fn cause(&self) -> Option<CancelCause> {
        self.inner.cause.lock().clone()
    }

    pub fn cause_string(&self) -> Option<String> {
        self.cause().map(|cause| cause.display())
    }

    pub async fn cancelled(&self) {
        loop {
            if self.is_cancelled() {
                return;
            }
            let notified = self.inner.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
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
    pub(crate) fn start(runtime: &TracingRuntime, name: &str, parent: &TraceContext, attrs: impl FnOnce() -> Vec<SpanAttribute>) -> Self {
        let (context, parent_span_id) = tracing::start_server_span_context_with_runtime(runtime, parent, false);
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
        let Some(span) = &mut self.recording else { return };
        let now = tracing::now_unix_nanos();
        if forward_send {
            span.push_event(SpanEvent { name: "log".into(), time_unix_nano: now,
                attributes: vec![string_attr("msg", "sending query to querier failed")], });
            span.status_error = true;
        }
        span.push_event(SpanEvent {name: "exception".into(), time_unix_nano: now,
            attributes: vec![string_attr("exception.message", message)], });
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
    SpanAttribute { key: key.to_owned(), value: SpanAttrValue::String(value.to_owned()) }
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
