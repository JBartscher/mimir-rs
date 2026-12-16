#![allow(clippy::unwrap_used)]
//! Scheduler span lifecycle, ported from pkg/scheduler/scheduler.go and scheduler_test.go.

mod support;

use std::sync::Arc;

use mimir_common::tracing::{ExportedSpan, SpanAttrValue};
use mimir_proto::httpgrpcpb::{Header, HttpRequest};
use mimir_proto::schedulerpb::{MetadataItem, ProtobufRequest, SchedulerToFrontendStatus};
use support::*;

fn string_attribute<'a>(span: &'a ExportedSpan, key: &str) -> Option<&'a str> {
    span.attributes.iter().find_map(|a| match &a.value {
        SpanAttrValue::String(value) if a.key == key => Some(value.as_str()),
        _ => None,
    })
}

#[tokio::test]
async fn dispatched_requests_export_one_connected_trace_for_each_payload() {
    const TRACEPARENT: &str = "00-11111111111111111111111111111111-2222222222222222-01";
    for message in [
        enqueue_message(
            1,
            "test",
            HttpRequest {
                headers: vec![Header {
                    key: "traceparent".into(),
                    values: vec![TRACEPARENT.into()],
                }],
                ..Default::default()
            },
        ),
        protobuf_enqueue_message(
            1,
            "test",
            ProtobufRequest {
                metadata: vec![MetadataItem {
                    key: "traceparent".into(),
                    value: vec![TRACEPARENT.into()],
                }],
                ..Default::default()
            },
        ),
    ] {
        let test = setup_scheduler(None, |_| {}).await;
        let (mut frontend, _) = init_frontend_loop(&test, "frontend-1").await;
        let response = send_frontend_message(&mut frontend, message).await;
        assert_eq!(response.status, SchedulerToFrontendStatus::OK as i32);
        let pending = pending_request(&test.scheduler, 1);
        let mut querier = init_querier_loop(&test, "querier-1").await;
        assert_eq!(recv_query_id(&mut querier).await, 1);
        // Sending is over, but execution is still outstanding until the worker replies.
        {
            let spans = test.spans.lock();
            let [enqueue, queued, forward] = spans.as_slice() else {
                panic!("unexpected spans: {spans:?}")
            };
            assert_eq!(
                (&*enqueue.name, &*queued.name, &*forward.name),
                ("enqueue", "queued", "forwardRequestToQuerier")
            );
            assert!(spans.iter().all(|span| span.trace_id == [0x11; 16]
                && span.end_time_unix_nano >= span.start_time_unix_nano));
            assert_eq!(enqueue.parent_span_id, Some([0x22; 8]));
            assert_eq!(pending.parent_span_context.span_id, enqueue.span_id);
            assert_eq!(queued.parent_span_id, Some(enqueue.span_id));
            assert_eq!(forward.parent_span_id, Some(queued.span_id));
            assert_eq!(string_attribute(forward, "querier_id"), Some("querier-1"));
        }
        finish_query(&mut querier).await;
        verify_no_pending(&test.scheduler).await;
    }
}

#[tokio::test]
async fn tracing_disabled_does_not_create_or_record_request_spans() {
    let test =
        setup_scheduler_with_trace_recording(None, Arc::new(NopLogger), |_| {}, None, false).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-1").await;
    for id in 1..=2 {
        let mut msg = enqueue_message(id, "test", HttpRequest::default());
        msg.root_query_id = format!("root-{id}");
        assert_eq!(
            send_frontend_message(&mut frontend, msg).await.status,
            SchedulerToFrontendStatus::OK as i32
        );
        let request = pending_request(&test.scheduler, id);
        assert!(!request.parent_span_context.is_valid());
        assert!(request.queue_span.lock().is_none());
    }
    let mut querier = init_querier_loop(&test, "querier-1").await;
    for id in 1..=2 {
        assert_eq!(recv_query_id(&mut querier).await, id);
        finish_query(&mut querier).await;
    }
    verify_no_pending(&test.scheduler).await;
    assert!(test.spans.lock().is_empty());
}

#[tokio::test]
async fn rejected_enqueue_is_exported_but_never_queued() {
    let test = setup_scheduler(None, |cfg| cfg.max_outstanding_per_tenant = 1).await;
    let (mut frontend, _) = init_frontend_loop(&test, "frontend-1").await;
    assert_eq!(
        send_frontend_message(
            &mut frontend,
            enqueue_message(1, "test", HttpRequest::default())
        )
        .await
        .status,
        SchedulerToFrontendStatus::OK as i32
    );
    test.spans.lock().clear();
    let mut rejected = enqueue_message(2, "test", HttpRequest::default());
    rejected.root_query_id = "rejected-root".into();
    assert_eq!(
        send_frontend_message(&mut frontend, rejected).await.status,
        SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32
    );
    let spans = test.spans.lock();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "enqueue");
    assert_eq!(
        string_attribute(&spans[0], mimir_common::rootqueryid::FIELD_NAME),
        Some("rejected-root")
    );
    assert_eq!(spans[0].events()[0].name, "exception");
}
