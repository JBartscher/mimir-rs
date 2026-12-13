//! Frontend/querier loops and error forwarding for the query scheduler.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use futures::Stream;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::queue::consumer_connections::ConsumerWorkerDequeueRequest;
use mimir_common::queue::{QueueError, ReservationOutcome};
use mimir_common::rootqueryid;

use mimir_common::tenant::inject_org_id_into_grpc_metadata;
use mimir_common::tracing::{self, SpanAttrValue};
use mimir_proto::httpgrpcpb::HttpResponse;
use mimir_proto::schedulerpb::{
    self, FrontendToScheduler, SchedulerToFrontend, SchedulerToQuerier,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tonic::Status;

use crate::scheduler::{
    ConnectedFrontend, ERR_QUEUE_RESERVATION_DISABLED, ERR_SCHEDULER_IS_NOT_RUNNING,
    RESERVATION_REJECTED_DISABLED, RESERVATION_REJECTED_DUPLICATE, RESERVATION_REJECTED_INVALID,
    RESERVATION_REJECTED_SLOTS_ABOVE_LIMIT,
};
use crate::scheduler_helpers::{
    cancel_reason, cancelled_request_error_forward_outcome, debug_log,
    frontend_error_forward_outcome, log_queue_reservation_error, queue_error_response, warn_log,
};
use crate::scheduler_queue::SchedulerQueue;
use crate::scheduler_request::{request_log_fields, string_attr, QueueSpan, RequestContext, RequestKey, SchedulerRequest};

impl crate::scheduler::Scheduler {
    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn frontend_connected(
        &self,
        msg: &FrontendToScheduler,
    ) -> Result<(String, RequestContext), Status> {
        if msg.r#type != schedulerpb::FrontendToSchedulerType::INIT as i32
            || msg.frontend_address.is_empty()
        {
            return Err(Status::unknown("no frontend address"));
        }
        let _admission = self.inner.frontend_lifecycle.lock().await;
        let mut connected = self.inner.connected_frontends.lock();
        let frontend = connected
            .entry(msg.frontend_address.clone())
            .or_insert_with(|| ConnectedFrontend {
                connections: 0,
                ctx: RequestContext::new(),
            });
        frontend.connections += 1;
        Ok((msg.frontend_address.clone(), frontend.ctx.clone()))
    }

    fn cancel_frontend_connection(&self, frontend_address: &str) -> bool {
        let mut connected = self.inner.connected_frontends.lock();
        let Some(frontend) = connected.get_mut(frontend_address) else {
            return false;
        };
        frontend.connections -= 1;
        if frontend.connections > 0 {
            return false;
        }
        let frontend = connected.remove(frontend_address).expect("entry checked above");
        frontend.ctx.cancel_frontend_disconnected();
        true
    }

    pub async fn frontend_disconnected(&self, frontend_address: &str) {
        let admission = self.inner.frontend_lifecycle.clone().lock_owned().await;
        if !self.cancel_frontend_connection(frontend_address) {
            return;
        }
        let mut closed = Vec::new();
        if self.inner.cfg.queue_reservation_enabled {
            match self
                .inner
                .queue
                .close_reservations_of_owner(frontend_address, admission)
                .await
            {
                Ok(reservations) => closed = reservations,
                Err(error) => log_queue_reservation_error(
                    self.inner.log.as_ref(),
                    "failed to close the reservations of a disconnected frontend",
                    &error,
                    &[("addr", frontend_address)],
                ),
            }
        }
        for reservation in closed {
            self.count_closed_reservation(&reservation);
        }
    }

    pub async fn enqueue_request(
        &self,
        frontend_addr: &str,
        msg: &FrontendToScheduler,
        parent_ctx: &RequestContext,
    ) -> Result<(), QueueError> {
        let runtime = self.trace_runtime();
        let mut enqueue_span = runtime.map(|rt| {
            let parent = parent_span_context_for_message(msg, &rt.propagators);
            QueueSpan::start(rt, "enqueue", &parent, || {
                if msg.root_query_id.is_empty() { Vec::new() } else { vec![string_attr(rootqueryid::FIELD_NAME, &msg.root_query_id)] }
            })
        });
        let enqueue_context = enqueue_span.as_ref().map(|s| s.context.clone()).unwrap_or_default();
        let result = self.enqueue_with_context(frontend_addr, msg, parent_ctx, enqueue_context).await;
        if let (Some(rt), Some(mut span)) = (runtime, enqueue_span.take()) {
            if let Err(error) = &result { span.record_error(&error.to_string(), false); }
            span.end(rt);
        }
        result
    }

    async fn enqueue_with_context(&self, frontend_addr: &str, msg: &FrontendToScheduler, parent_ctx: &RequestContext, enqueue_context: tracing::TraceContext) -> Result<(), QueueError> {
        let user_id = msg.user_id.clone();
        let mut req = SchedulerRequest {
            frontend_addr: frontend_addr.to_string(),
            user_id: user_id.clone(),
            query_id: msg.query_id,
            root_query_id: msg.root_query_id.clone(),
            http_request: None,
            protobuf_request: None,
            stats_enabled: msg.stats_enabled,
            additional_queue_dimensions: msg.additional_queue_dimensions.clone(),
            enqueue_time: SystemTime::now(),
            dispatched: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            ctx: parent_ctx.child(),
            queue_span: Arc::new(Mutex::new(None)),
            parent_span_context: enqueue_context,
            reservation: Arc::new(Mutex::new(None)),
        };
        match &msg.payload {
            Some(schedulerpb::frontend_to_scheduler::Payload::HttpRequest(request)) => {
                req.http_request = Some(request.clone());
            }
            Some(schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(request)) => {
                req.protobuf_request = Some(request.clone());
            }
            None => {
                return Err(QueueError::Other(format!(
                    "unsupported payload type: {:?}",
                    msg.payload
                )))
            }
        }
        if let Some(rt) = self.trace_runtime() {
            *req.queue_span.lock() = Some(QueueSpan::start(rt, "queued", &req.parent_span_context, Vec::new));
        }
        req.enqueue_time = SystemTime::now();

        let pending_req = req.clone();
        let scheduler = self.clone_for_callback();
        self.inner.queue.enqueue_handoff(
            Arc::downgrade(&scheduler), req, &msg.reservation_id, move |reservation| {
                if let Some(reservation) = reservation {
                    pending_req.set_reservation(reservation);
                }
                scheduler.inner.active_users.lock().update_user_timestamp(&user_id, SystemTime::now());
                scheduler.add_request_to_pending(pending_req);
            },
        ).await
    }

    pub(crate) async fn fail_abandoned_handoff(&self, req: SchedulerRequest) {
        let span = req.queue_span.lock().take();
        if let (Some(span), Some(rt)) = (span, self.trace_runtime()) { span.end(rt); }
        self.forward_error_to_frontend(&req.ctx, &req, "querier disconnected during request handoff").await;
        req.finish_reserved_sub_request();
        self.cancel_request_and_remove_from_pending(&req.key(), "request complete");
    }

    pub async fn create_reservation(
        &self,
        frontend_address: &str,
        msg: &FrontendToScheduler,
    ) -> SchedulerToFrontend {
        let user_label = if mimir_common::tenant::parse_tenant_ids(&msg.user_id).is_ok() {
            msg.user_id.clone()
        } else {
            String::new()
        };
        if !self.inner.cfg.queue_reservation_enabled {
            self.count_rejected_reservation(&user_label, RESERVATION_REJECTED_DISABLED);
            return SchedulerToFrontend {
                status: schedulerpb::SchedulerToFrontendStatus::ERROR as i32,
                error: ERR_QUEUE_RESERVATION_DISABLED.to_string(),
                queue_reservation_supported: false,
            };
        }
        let invalid = if msg.slots == 0 || msg.slots > i64::MAX as u64 {
            Some("invalid slot count")
        } else if msg.reservation_id.is_empty() {
            Some("invalid reservation ID")
        } else {
            None
        };
        if let Some(invalid) = invalid {
            self.count_rejected_reservation(&user_label, RESERVATION_REJECTED_INVALID);
            return SchedulerToFrontend {
                status: schedulerpb::SchedulerToFrontendStatus::ERROR as i32,
                error: invalid.to_string(),
                queue_reservation_supported: false,
            };
        }
        let now = SystemTime::now();
        let key = mimir_common::queue::ReservationKey {
            owner: frontend_address.to_string(),
            id: msg.reservation_id.clone(),
        };
        let result = self
            .inner
            .queue
            .open_reservation(
                key,
                &msg.user_id,
                &msg.root_query_id,
                msg.slots as usize,
                now,
            )
            .await;
        let mut rejected_for_tenant = false;
        match &result {
            Ok(()) | Err(QueueError::Stopped) => {}
            Err(QueueError::ReservationRejected(rejected)) => {
                rejected_for_tenant = true;
                self.count_rejected_reservation(
                    &user_label,
                    crate::scheduler::RESERVATION_REJECTED_PER_TENANT_LIMIT,
                );
                warn_log(
                    self.inner.log.as_ref(),
                    &rootqueryid::append_log_fields(
                        vec![
                            "msg".into(),
                            "rejected reservation because the tenant has too many outstanding requests".into(),
                            "tenant".into(),
                            msg.user_id.clone(),
                            "addr".into(),
                            frontend_address.to_string(),
                            "reservation_id".into(),
                            msg.reservation_id.clone(),
                            "requested".into(),
                            rejected.requested.to_string(),
                            "queued".into(),
                            rejected.queued.to_string(),
                            "idle".into(),
                            rejected.idle.to_string(),
                            "max_tenant_queue_size".into(),
                            rejected.max_tenant_queue_size.to_string(),
                        ],
                        &msg.root_query_id,
                    ),
                );
            }
            Err(QueueError::ReservationExists) => {
                self.count_rejected_reservation(&user_label, RESERVATION_REJECTED_DUPLICATE);
            }
            Err(QueueError::ReservationExceedsCap) => {
                self.count_rejected_reservation(
                    &user_label,
                    RESERVATION_REJECTED_SLOTS_ABOVE_LIMIT,
                );
            }
            Err(error) => {
                warn_log(
                    self.inner.log.as_ref(),
                    &rootqueryid::append_log_fields(
                        vec![
                            "msg".into(),
                            "rejected an invalid reservation".into(),
                            "addr".into(),
                            frontend_address.to_string(),
                            "reservation_id".into(),
                            msg.reservation_id.clone(),
                            "err".into(),
                            error.to_string(),
                        ],
                        &msg.root_query_id,
                    ),
                );
                self.count_rejected_reservation(&user_label, RESERVATION_REJECTED_INVALID);
            }
        }
        if result.is_ok() || rejected_for_tenant {
            self.inner
                .active_users
                .lock()
                .update_user_timestamp(&msg.user_id, now);
        }
        queue_error_response(result.err().as_ref())
    }

    fn count_rejected_reservation(&self, user_label: &str, reason: &str) {
        self.inner
            .metrics
            .rejected_reservations
            .with_label_values(&[user_label, reason])
            .inc();
        if !user_label.is_empty() {
            self.inner
                .active_users
                .lock()
                .update_user_timestamp(user_label, SystemTime::now());
        }
    }

    pub async fn close_reservation(
        &self,
        frontend_address: &str,
        msg: &FrontendToScheduler,
        outcome: ReservationOutcome,
    ) -> SchedulerToFrontend {
        let key = mimir_common::queue::ReservationKey {
            owner: frontend_address.to_string(),
            id: msg.reservation_id.clone(),
        };
        let result = match outcome {
            ReservationOutcome::Completed => self.inner.queue.complete_reservation(key).await,
            _ => self.inner.queue.abort_reservation(key).await,
        };
        match result {
            Ok(Some(closed)) => self.count_closed_reservation(&closed),
            Ok(None) => debug_log(
                self.inner.log.as_ref(),
                &rootqueryid::append_log_fields(
                    vec![
                        "msg".into(),
                        "no open reservation to close".into(),
                        "addr".into(),
                        frontend_address.to_string(),
                        "reservation_id".into(),
                        msg.reservation_id.clone(),
                        "outcome".into(),
                        outcome.as_str().to_string(),
                    ],
                    &msg.root_query_id,
                ),
            ),
            Err(error) => log_queue_reservation_error(
                self.inner.log.as_ref(),
                "failed to close a reservation",
                &error,
                &[
                    ("addr", frontend_address),
                    ("reservation_id", &msg.reservation_id),
                    ("outcome", outcome.as_str()),
                ],
            ),
        }
        SchedulerToFrontend {
            status: schedulerpb::SchedulerToFrontendStatus::OK as i32,
            error: String::new(),
            queue_reservation_supported: false,
        }
    }

    pub(crate) fn count_closed_reservation(&self, closed: &mimir_common::queue::ClosedReservation) {
        self.inner
            .metrics
            .reservations_closed
            .with_label_values(&[&closed.tenant_id, closed.outcome.as_str()])
            .inc();
        self.inner
            .active_users
            .lock()
            .update_user_timestamp(&closed.tenant_id, SystemTime::now());
    }

    pub async fn forward_error_to_frontend(
        &self,
        ctx: &RequestContext,
        req: &SchedulerRequest,
        request_err: &str,
    ) {
        let outcome = tokio::select! {
            biased;
            _ = ctx.cancelled() => cancelled_request_error_forward_outcome(ctx),
            outcome = self.forward_error_to_frontend_inner(ctx, req, request_err) => outcome,
        };
        self.inner
            .metrics
            .frontend_error_forwards
            .with_label_values(&[&outcome])
            .inc();
    }

    async fn forward_error_to_frontend_inner(
        &self,
        ctx: &RequestContext,
        req: &SchedulerRequest,
        request_err: &str,
    ) -> String {
        if ctx.is_cancelled() {
            let outcome = cancelled_request_error_forward_outcome(ctx);
            warn_log(
                self.inner.log.as_ref(),
                &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                    .into_iter()
                    .chain([
                        "msg".into(),
                        "not forwarding error to frontend, because the request context is cancelled"
                            .into(),
                        "frontend".into(),
                        req.frontend_addr.clone(),
                        "cause".into(),
                        ctx.cause_string().unwrap_or_default(),
                        "requestErr".into(),
                        request_err.to_string(),
                    ])
                    .collect::<Vec<_>>(),
            );
            return outcome;
        }
        let grpc_cfg = &self.inner.cfg.grpc_client_config;
        let tls = match grpc_cfg.tls_client_config() {
            Ok(tls) => tls,
            Err(error) => {
                warn_log(
                    self.inner.log.as_ref(),
                    &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                        .into_iter()
                        .chain([
                            "msg".into(),
                            "failed to create gRPC options for the connection to frontend to report error"
                                .into(),
                            "frontend".into(),
                            req.frontend_addr.clone(),
                            "err".into(),
                            error,
                            "requestErr".into(),
                            request_err.to_string(),
                        ])
                        .collect::<Vec<_>>(),
                );
                return "other".to_string();
            }
        };
        let connector = match crate::grpc_client::connector_for(
            tls,
            grpc_cfg.tls_enabled,
            grpc_cfg.connect_timeout,
        ) {
            Ok(connector) => connector,
            Err(error) => {
                warn_log(
                    self.inner.log.as_ref(),
                    &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                        .into_iter()
                        .chain([
                            "msg".into(),
                            "failed to create gRPC options for the connection to frontend to report error"
                                .into(),
                            "frontend".into(),
                            req.frontend_addr.clone(),
                            "err".into(),
                            error,
                            "requestErr".into(),
                            request_err.to_string(),
                        ])
                        .collect::<Vec<_>>(),
                );
                return "other".to_string();
            }
        };
        let channel = match tonic::transport::Endpoint::from_shared(format!(
            "http://{}",
            req.frontend_addr
        )) {
            Ok(endpoint) => {
                let endpoint = match grpc_cfg.apply_to_endpoint(endpoint) {
                    Ok(endpoint) => endpoint,
                    Err(error) => {
                        warn_log(
                            self.inner.log.as_ref(),
                            &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                                .into_iter()
                                .chain([
                                    "msg".into(),
                                    "failed to create gRPC options for the connection to frontend to report error"
                                        .into(),
                                    "frontend".into(),
                                    req.frontend_addr.clone(),
                                    "err".into(),
                                    error,
                                    "requestErr".into(),
                                    request_err.to_string(),
                                ])
                                .collect::<Vec<_>>(),
                        );
                        return "other".to_string();
                    }
                };
                match endpoint.connect_with_connector(connector).await {
                    Ok(channel) => channel,
                    Err(_) => return "unavailable".to_string(),
                }
            }
            Err(error) => {
                warn_log(
                    self.inner.log.as_ref(),
                    &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                        .into_iter()
                        .chain([
                            "msg".into(),
                            "failed to create gRPC options for the connection to frontend to report error"
                                .into(),
                            "frontend".into(),
                            req.frontend_addr.clone(),
                            "err".into(),
                            error.to_string(),
                            "requestErr".into(),
                            request_err.to_string(),
                        ])
                        .collect::<Vec<_>>(),
                );
                return "other".to_string();
            }
        };
        let channel = mimir_common::grpc_compression::GrpcCompressionChannel::new(
            channel,
            &grpc_cfg.grpc_compression,
            grpc_cfg.max_recv_msg_size.max(0) as usize,
            grpc_cfg.max_send_msg_size.max(0) as usize,
        );
        let mut client =
            mimir_proto::frontendv2pb::frontend_for_querier_client::FrontendForQuerierClient::new(
                channel,
            )
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        let mut metadata = tonic::metadata::MetadataMap::new();
        let _ = inject_org_id_into_grpc_metadata(&mut metadata, &req.user_id);
        if req.http_request.is_some() {
            let label = &grpc_cfg.cluster_validation_label;
            if !label.is_empty() {
                let Ok(value) = label.parse() else { return "other".to_string() };
                metadata.insert("x-cluster", value);
            }
            let request = mimir_proto::frontendv2pb::QueryResultRequest {
                query_id: req.query_id,
                http_response: Some(HttpResponse {
                    code: 500,
                    headers: Vec::new(),
                    body: request_err.as_bytes().to_vec().into(),
                }),
                stats: None,
            };
            let mut tonic_request = tonic::Request::new(request);
            *tonic_request.metadata_mut() = metadata;
            let result = client.query_result(tonic_request).await.map_err(|status| {
                if label.is_empty() || !is_invalid_cluster_label(&status) {
                    return status;
                }
                let method = "/frontendv2pb.FrontendForQuerier/QueryResult";
                let message = format!("request rejected by the server: {}", status.message());
                self.inner.metrics.invalid_cluster_validation.with_label_values(&[method]).inc();
                self.inner.log.log(LogLevel::Warn, &[("msg", &message), ("method", method), ("cluster_validation_label", label)]);
                Status::internal(message)
            });
            match result {
                Ok(_) => "success".to_string(),
                Err(status) => {
                    let outcome = frontend_error_forward_outcome(ctx, &status);
                    warn_log(
                        self.inner.log.as_ref(),
                        &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                            .into_iter()
                            .chain([
                                "msg".into(),
                                "failed to forward error to frontend".into(),
                                "frontend".into(),
                                req.frontend_addr.clone(),
                                "err".into(),
                                status.to_string(),
                                "requestErr".into(),
                                request_err.to_string(),
                            ])
                            .collect::<Vec<_>>(),
                    );
                    outcome
                }
            }
        } else {
            let (tx, rx) = mpsc::channel(1);
            let _ = tx
                .send(mimir_proto::frontendv2pb::QueryResultStreamRequest {
                    query_id: req.query_id,
                    data: Some(
                        mimir_proto::frontendv2pb::query_result_stream_request::Data::Error(
                            mimir_proto::querierpb::Error {
                                r#type: mimir_proto::cortexpb::QueryErrorType::Internal as i32,
                                message: request_err.to_string(),
                            },
                        ),
                    ),
                })
                .await;
            drop(tx);
            let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
            let mut tonic_request = tonic::Request::new(stream);
            *tonic_request.metadata_mut() = metadata;
            match client.query_result_stream(tonic_request).await {
                Ok(_) => "success".to_string(),
                Err(status) => {
                    let outcome = frontend_error_forward_outcome(ctx, &status);
                    warn_log(
                        self.inner.log.as_ref(),
                        &request_log_fields(&req.user_id, req.query_id, &req.root_query_id)
                            .into_iter()
                            .chain([
                                "msg".into(),
                                "failed to close stream to frontend after forwarding error".into(),
                                "frontend".into(),
                                req.frontend_addr.clone(),
                                "err".into(),
                                status.to_string(),
                                "requestErr".into(),
                                request_err.to_string(),
                            ])
                            .collect::<Vec<_>>(),
                    );
                    outcome
                }
            }
        }
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn frontend_loop_with_io<T: FrontendLoopIo>(&self, io: &mut T) -> Result<(), Status> {
        let init = match io.recv().await? {
            Some(msg) => msg,
            None => return Err(Status::unknown("no frontend address")),
        };
        let (frontend_address, frontend_ctx) = self.frontend_connected(&init).await?;
        let result = self
            .frontend_loop_after_init(io, &frontend_address, &frontend_ctx)
            .await;
        self.frontend_disconnected(&frontend_address).await;
        result
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn frontend_loop_after_init<T: FrontendLoopIo>(
        &self,
        io: &mut T,
        frontend_address: &str,
        frontend_ctx: &RequestContext,
    ) -> Result<(), Status> {
        if self.is_running() {
            io.send(SchedulerToFrontend {
                status: schedulerpb::SchedulerToFrontendStatus::OK as i32,
                error: String::new(),
                queue_reservation_supported: self.inner.cfg.queue_reservation_enabled,
            })
            .await?;
        }
        while self.is_running() {
            let Some(msg) = io.recv().await? else {
                return Ok(());
            };
            if !self.is_running() {
                break;
            }
            let response = match schedulerpb::FrontendToSchedulerType::try_from(msg.r#type) {
                Ok(schedulerpb::FrontendToSchedulerType::ENQUEUE) => {
                    let result = self
                        .enqueue_request(frontend_address, &msg, frontend_ctx)
                        .await;
                    if let Err(error) = &result {
                        match error {
                            QueueError::TooManyRequests | QueueError::ReservationRejected(_) => {
                                warn_log(
                                    self.inner.log.as_ref(),
                                    &request_log_fields(
                                        &msg.user_id,
                                        msg.query_id,
                                        &msg.root_query_id,
                                    )
                                    .into_iter()
                                    .chain([
                                        "msg".into(),
                                        "rejected request because the tenant has too many outstanding requests"
                                            .into(),
                                        "addr".into(),
                                        frontend_address.to_string(),
                                    ])
                                    .collect::<Vec<_>>(),
                                );
                            }
                            QueueError::ReservationNoIdleSlot
                            | QueueError::ReservationOtherTenant => {
                                warn_log(
                                    self.inner.log.as_ref(),
                                    &request_log_fields(
                                        &msg.user_id,
                                        msg.query_id,
                                        &msg.root_query_id,
                                    )
                                    .into_iter()
                                    .chain([
                                        "msg".into(),
                                        "rejected a sub-request that breaks the reservation contract"
                                            .into(),
                                        "addr".into(),
                                        frontend_address.to_string(),
                                        "reservation_id".into(),
                                        msg.reservation_id.clone(),
                                        "err".into(),
                                        error.to_string(),
                                    ])
                                    .collect::<Vec<_>>(),
                                );
                            }
                            _ => {}
                        }
                    }
                    queue_error_response(result.err().as_ref())
                }
                Ok(schedulerpb::FrontendToSchedulerType::RESERVE) => {
                    self.create_reservation(frontend_address, &msg).await
                }
                Ok(schedulerpb::FrontendToSchedulerType::COMPLETE_RESERVATION) => {
                    self.close_reservation(frontend_address, &msg, ReservationOutcome::Completed)
                        .await
                }
                Ok(schedulerpb::FrontendToSchedulerType::CANCEL) => {
                    if msg.query_id == 0 && !msg.reservation_id.is_empty() {
                        self.close_reservation(frontend_address, &msg, ReservationOutcome::Aborted)
                            .await
                    } else {
                        let key = RequestKey {
                            frontend_addr: frontend_address.to_string(),
                            query_id: msg.query_id,
                        };
                        let req = self.cancel_request_and_remove_from_pending(
                            &key,
                            "frontend cancelled query",
                        );
                        self.inner.queue.mark_request_completed(req.as_ref());
                        SchedulerToFrontend {
                            status: schedulerpb::SchedulerToFrontendStatus::OK as i32,
                            error: String::new(),
                            queue_reservation_supported: false,
                        }
                    }
                }
                _ => return Err(Status::unknown("unknown request type")),
            };
            if let Err(error) = io.send(response.clone()).await {
                if msg.r#type == schedulerpb::FrontendToSchedulerType::RESERVE as i32
                    && response.status == schedulerpb::SchedulerToFrontendStatus::OK as i32
                {
                    self.close_reservation(frontend_address, &msg, ReservationOutcome::Aborted)
                        .await;
                }
                return Err(error);
            }
        }
        io.send(SchedulerToFrontend {
            status: schedulerpb::SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
            error: String::new(),
            queue_reservation_supported: false,
        })
        .await
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn querier_loop_with_io<T: QuerierLoopIo>(
        &self,
        io: &mut T,
        consumer_ctx: mimir_common::queue::consumer_connections::ConsumerContext,
    ) -> Result<(), Status> {
        let first = io.recv().await?.unwrap_or_default();
        let querier_id = first.querier_id;
        let conn = mimir_common::queue::ConsumerWorkerConn::new_unregistered(
            consumer_ctx.clone(),
            querier_id.clone(),
        );
        // Ensure a disconnected querier's consumer-worker connection is canceled even if the
        // task is aborted while waiting in the queue.
        let _cancel_on_drop = CancelOnDrop(consumer_ctx);
        let conn = self
            .inner
            .queue
            .await_register_querier_worker_conn(conn)
            .await
            .map_err(|error| transform_request_queue_error(error, self.is_running()))?;
        let result = self.querier_loop_registered(io, &conn, &querier_id).await;
        self.inner.queue.submit_unregister_querier_worker_conn(conn);
        result
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn querier_loop_registered<T: QuerierLoopIo>(
        &self,
        io: &mut T,
        conn: &mimir_common::queue::ConsumerWorkerConn,
        querier_id: &str,
    ) -> Result<(), Status> {
        let mut last_tenant_idx = mimir_common::queue::first_tenant();
        while self.is_running_or_stopping() {
            let dequeue_req = ConsumerWorkerDequeueRequest::new(conn.clone(), last_tenant_idx);
            // Go's ConsumerWorkerConn uses the gRPC stream context, which is canceled as soon
            // as the querier disconnects. tonic has no stream context, so watch the inbound
            // stream alongside the queue wait: EOF/error means the querier is gone and the
            // queue must stop tracking its worker connection.
            let (item, idx, result) = tokio::select! {
                dequeued = self.inner.queue.await_request_for_querier(dequeue_req) => dequeued,
                incoming = io.recv() => {
                    return match incoming {
                        Ok(Some(_)) => Err(Status::internal("unexpected message from querier")),
                        Ok(None) => Ok(()),
                        Err(error) => Err(error),
                    };
                }
            };
            if let Err(error) = result {
                return Err(transform_request_queue_error(error, self.is_running()));
            }
            last_tenant_idx = idx;
            let Some(item) = item else {
                continue;
            };
            let scheduler_req = match item.downcast::<SchedulerRequest>() {
                Ok(req) => *req,
                Err(_) => return Err(Status::internal("queued item has wrong type")),
            };
            let queue_time = SystemTime::now()
                .duration_since(scheduler_req.enqueue_time)
                .unwrap_or(Duration::ZERO);
            let additional = scheduler_req.additional_queue_dimensions.join(":");
            self.inner
                .metrics
                .queue_duration
                .with_label_values(&[&scheduler_req.user_id, &additional])
                .observe(queue_time.as_secs_f64());
            let queued = scheduler_req.queue_span.lock().take();
            let queue_context = match (queued, self.trace_runtime()) {
                (Some(span), Some(rt)) => span.end(rt),
                _ => tracing::TraceContext::default(),
            };
            if scheduler_req.ctx.is_cancelled() {
                self.inner
                    .metrics
                    .cancelled_requests
                    .with_label_values(&[
                        &scheduler_req.user_id,
                        "queued",
                        &cancel_reason(&scheduler_req.ctx),
                    ])
                    .inc();
                self.cancel_request_and_remove_from_pending(
                    &scheduler_req.key(),
                    "request cancelled",
                );
                self.inner
                    .queue
                    .mark_request_completed(Some(&scheduler_req));
                scheduler_req.finish_reserved_sub_request();
                last_tenant_idx = last_tenant_idx.reuse_last_tenant();
                continue;
            }
            let result = self
                .forward_request_to_querier(io, querier_id, &scheduler_req, queue_time, &queue_context)
                .await;
            scheduler_req.finish_reserved_sub_request();
            result?;
        }
        Err(Status::unknown(ERR_SCHEDULER_IS_NOT_RUNNING))
    }

    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn forward_request_to_querier<T: QuerierLoopIo>(
        &self,
        io: &mut T,
        querier_id: &str,
        req: &SchedulerRequest,
        queue_time: Duration,
        queue_context: &tracing::TraceContext,
    ) -> Result<(), Status> {
        req.mark_dispatched();
        self.inner.queue.mark_request_sent(req);
        let _guard = RequestCompletionGuard {
            queue: self.inner.queue.clone(),
            req: req.clone(),
            scheduler: self.clone_for_callback(),
            armed: true,
        };
        let runtime = self.trace_runtime();
        let forward = runtime.map(|rt| QueueSpan::start(rt, "forwardRequestToQuerier", queue_context, || vec![string_attr("querier_id", querier_id)]));
        let message = SchedulerToQuerier {
            query_id: req.query_id,
            frontend_address: req.frontend_addr.clone(),
            user_id: req.user_id.clone(),
            stats_enabled: req.stats_enabled,
            queue_time_nanos: queue_time.as_nanos() as i64,
            root_query_id: req.root_query_id.clone(),
            payload: if let Some(request) = &req.http_request {
                Some(schedulerpb::scheduler_to_querier::Payload::HttpRequest(
                    request.clone(),
                ))
            } else {
                req.protobuf_request.as_ref().map(|request| {
                    schedulerpb::scheduler_to_querier::Payload::ProtobufRequest(request.clone())
                })
            },
        };
        let sent = if message.payload.is_none() {
            Err(Status::unknown("queued request contains neither a HTTP nor a Protobuf payload, this should never happen"))
        } else {
            io.send(message).await
        };
        if let (Some(rt), Some(mut span)) = (runtime, forward) {
            if let Err(error) = &sent { span.record_error(error.message(), true); }
            span.end(rt);
        }
        if let Err(error) = sent {
            let message = format!(
                "failed to send query to querier '{}': {}",
                querier_id, error
            );
            self.inner
                .metrics
                .querier_request_failures
                .with_label_values(&[&req.user_id])
                .inc();
            self.forward_error_to_frontend(&req.ctx, req, &message)
                .await;
            return Err(Status::unknown(message));
        }
        let receive = tokio::select! {
            biased;
            _ = req.ctx.cancelled() => {
                self.inner
                    .metrics
                    .cancelled_requests
                    .with_label_values(&[
                        &req.user_id,
                        "dispatched",
                        &cancel_reason(&req.ctx),
                    ])
                    .inc();
                return Err(Status::cancelled(
                    req.ctx
                        .cause_string()
                        .unwrap_or_else(|| "context canceled".to_string()),
                ));
            }
            result = io.recv() => result,
        };
        match receive {
            Ok(Some(_)) => Ok(()),
            Ok(None) => {
                let message = format!(
                    "failed to receive response from querier '{}': EOF",
                    querier_id
                );
                self.inner
                    .metrics
                    .querier_request_failures
                    .with_label_values(&[&req.user_id])
                    .inc();
                self.forward_error_to_frontend(&req.ctx, req, &message)
                    .await;
                Err(Status::unknown(message))
            }
            Err(error) => {
                let message = format!(
                    "failed to receive response from querier '{}': {}",
                    querier_id, error
                );
                self.inner
                    .metrics
                    .querier_request_failures
                    .with_label_values(&[&req.user_id])
                    .inc();
                self.forward_error_to_frontend(&req.ctx, req, &message)
                    .await;
                Err(Status::unknown(message))
            }
        }
    }

    pub async fn notify_querier_shutdown(
        &self,
        request: &schedulerpb::NotifyQuerierShutdownRequest,
    ) -> schedulerpb::NotifyQuerierShutdownResponse {
        self.inner
            .queue
            .submit_notify_querier_shutdown(request.querier_id.clone());
        schedulerpb::NotifyQuerierShutdownResponse {}
    }
}

fn is_invalid_cluster_label(status: &Status) -> bool {
    use mimir_proto::grpcutilpb::{decode_status_details, unpack_any, ErrorCause, ErrorDetails, GRPCUTIL_ERROR_DETAILS_TYPE_URL};
    let Ok(status) = decode_status_details(status) else { return false };
    let [detail] = status.details.as_slice() else { return false };
    unpack_any::<ErrorDetails>(detail, GRPCUTIL_ERROR_DETAILS_TYPE_URL)
        .and_then(Result::ok)
        .is_some_and(|details| details.cause == ErrorCause::WrongClusterValidationLabel as i32)
}

struct CancelOnDrop(
    mimir_common::queue::consumer_connections::ConsumerContext,
);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct RequestCompletionGuard {
    queue: Arc<SchedulerQueue>,
    req: SchedulerRequest,
    scheduler: Arc<crate::scheduler::Scheduler>,
    armed: bool,
}

impl Drop for RequestCompletionGuard {
    fn drop(&mut self) {
        if self.armed {
            self.queue.mark_request_completed(Some(&self.req));
            self.scheduler
                .cancel_request_and_remove_from_pending(&self.req.key(), "request complete");
        }
    }
}

fn transform_request_queue_error(error: QueueError, is_running: bool) -> Status {
    if matches!(error, QueueError::Stopped) && !is_running {
        Status::unknown(ERR_SCHEDULER_IS_NOT_RUNNING)
    } else {
        Status::unknown(error.to_string())
    }
}

pub(crate) fn parent_span_context_for_message(
    msg: &FrontendToScheduler,
    propagators: &tracing::PropagatorSet,
) -> tracing::TraceContext {
    match &msg.payload {
        Some(schedulerpb::frontend_to_scheduler::Payload::HttpRequest(request)) => {
            let headers = request.headers.iter().flat_map(|header| {
                header
                    .values
                    .iter()
                    .map(move |value| (header.key.as_str(), value.as_str()))
            });
            tracing::extract_from_headers(headers, propagators)
        }
        Some(schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(request)) => {
            let metadata = schedulerpb::metadata_slice_to_map(&request.metadata);
            let headers = metadata.iter().flat_map(|(key, values)| {
                values
                    .iter()
                    .map(move |value| (key.as_str(), value.as_str()))
            });
            tracing::extract_from_headers(headers, propagators)
        }
        None => mimir_common::tracing::TraceContext::default(),
    }
}

#[async_trait]
pub trait FrontendLoopIo: Send {
    async fn recv(&mut self) -> Result<Option<FrontendToScheduler>, Status>;
    async fn send(&mut self, message: SchedulerToFrontend) -> Result<(), Status>;
}

#[async_trait]
pub trait QuerierLoopIo: Send {
    async fn recv(&mut self) -> Result<Option<schedulerpb::QuerierToScheduler>, Status>;
    async fn send(&mut self, message: SchedulerToQuerier) -> Result<(), Status>;
    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    async fn send_error(&mut self, error: Status) -> Result<(), Status>;
}

pub struct ChannelFrontendLoopIo {
    incoming: tonic::Streaming<FrontendToScheduler>,
    outgoing: mpsc::UnboundedSender<Result<SchedulerToFrontend, Status>>,
}

impl ChannelFrontendLoopIo {
    pub fn new(
        incoming: tonic::Streaming<FrontendToScheduler>,
        outgoing: mpsc::UnboundedSender<Result<SchedulerToFrontend, Status>>,
    ) -> Self {
        Self { incoming, outgoing }
    }
}

impl ChannelFrontendLoopIo {
    #[allow(clippy::result_large_err)] // tonic::Status is the gRPC boundary error type.
    pub async fn send_error(&mut self, error: Status) -> Result<(), Status> {
        self.outgoing
            .send(Err(error))
            .map_err(|_| Status::unavailable("frontend stream closed"))
    }
}

#[async_trait]
impl FrontendLoopIo for ChannelFrontendLoopIo {
    async fn recv(&mut self) -> Result<Option<FrontendToScheduler>, Status> {
        self.incoming.message().await
    }

    async fn send(&mut self, message: SchedulerToFrontend) -> Result<(), Status> {
        self.outgoing
            .send(Ok(message))
            .map_err(|_| Status::unavailable("frontend stream closed"))
    }
}

pub struct ChannelQuerierLoopIo {
    incoming: tonic::Streaming<schedulerpb::QuerierToScheduler>,
    outgoing: mpsc::UnboundedSender<Result<SchedulerToQuerier, Status>>,
}

impl ChannelQuerierLoopIo {
    pub fn new(
        incoming: tonic::Streaming<schedulerpb::QuerierToScheduler>,
        outgoing: mpsc::UnboundedSender<Result<SchedulerToQuerier, Status>>,
    ) -> Self {
        Self { incoming, outgoing }
    }
}

#[async_trait]
impl QuerierLoopIo for ChannelQuerierLoopIo {
    async fn recv(&mut self) -> Result<Option<schedulerpb::QuerierToScheduler>, Status> {
        self.incoming.message().await
    }

    async fn send(&mut self, message: SchedulerToQuerier) -> Result<(), Status> {
        self.outgoing
            .send(Ok(message))
            .map_err(|_| Status::unavailable("querier stream closed"))
    }

    async fn send_error(&mut self, error: Status) -> Result<(), Status> {
        self.outgoing
            .send(Err(error))
            .map_err(|_| Status::unavailable("querier stream closed"))
    }
}

pub fn frontend_response_stream(
    rx: mpsc::UnboundedReceiver<Result<SchedulerToFrontend, Status>>,
) -> impl Stream<Item = Result<SchedulerToFrontend, Status>> + Send + 'static {
    tokio_stream::wrappers::UnboundedReceiverStream::new(rx)
}

pub fn querier_response_stream(
    rx: mpsc::UnboundedReceiver<Result<SchedulerToQuerier, Status>>,
) -> impl Stream<Item = Result<SchedulerToQuerier, Status>> + Send + 'static {
    tokio_stream::wrappers::UnboundedReceiverStream::new(rx)
}

#[allow(dead_code)]
fn _unused(_: HashMap<String, String>, _: LogLevel, _: &dyn Logger, _: SpanAttrValue) {}
