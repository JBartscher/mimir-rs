#![allow(clippy::unwrap_used)]
//! Scheduler gRPC wire behavior from pkg/scheduler/scheduler.go and pkg/util/grpcencoding/s2.
mod support;

use std::convert::Infallible;
use std::time::Duration;

use axum::body::Body;
use bytes::Bytes;
use http::{Request, StatusCode};
use mimir_proto::prost::Message;
use mimir_proto::schedulerpb::{
    FrontendToScheduler, FrontendToSchedulerType, NotifyQuerierShutdownRequest,
    SchedulerToFrontend, SchedulerToFrontendStatus,
};
use tonic::codec::{Codec, ProstCodec};
use tower::ServiceExt;

fn grpc_request(path: &str, codec: &str, body: Body) -> Request<tonic::body::BoxBody> {
    Request::post(path)
        .header("content-type", "application/grpc")
        .header("grpc-encoding", codec)
        .body(tonic::body::boxed(body))
        .unwrap()
}

fn frame(msg: impl Message, codec: Option<&str>) -> Bytes {
    let data = msg.encode_to_vec();
    let wire = match codec {
        Some("s2") => mimir_proto::s2::compress_framed(&data).unwrap(),
        Some("snappy") => mimir_proto::snappy::compress_framed(&data).unwrap(),
        None => data,
        _ => unreachable!(),
    };
    let mut framed = vec![u8::from(codec.is_some())];
    framed.extend_from_slice(&(wire.len() as u32).to_be_bytes());
    framed.extend_from_slice(&wire);
    Bytes::from(framed)
}

async fn next(rx: &mut tonic::Streaming<SchedulerToFrontend>) -> Option<SchedulerToFrontend> {
    tokio::time::timeout(Duration::from_secs(3), rx.message())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn compressed_frontend_loop_acknowledges_each_message_before_half_close() {
    let test = support::setup_scheduler(None, |_| {}).await;
    for codec in ["s2", "snappy"] {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, Infallible>>(4);
        let request = grpc_request(
            "/schedulerpb.SchedulerForFrontend/FrontendLoop",
            codec,
            Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx)),
        );
        let response = mimir_scheduler::frontend_server(test.scheduler.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert!(!response.headers().contains_key("grpc-status"));
        let mut stream = tonic::Streaming::new_response(
            ProstCodec::<FrontendToScheduler, SchedulerToFrontend>::default().decoder(),
            response.into_body(),
            StatusCode::OK,
            None,
            None,
        );
        let init = frame(
            FrontendToScheduler {
                frontend_address: codec.to_owned(),
                ..Default::default()
            },
            Some(codec),
        );
        tx.send(Ok(init.slice(..3))).await.unwrap();
        tx.send(Ok(init.slice(3..))).await.unwrap();

        assert_eq!(
            next(&mut stream).await.unwrap().status,
            SchedulerToFrontendStatus::OK as i32
        );
        let cancel = FrontendToScheduler {
            r#type: FrontendToSchedulerType::CANCEL as i32,
            query_id: 1,
            ..Default::default()
        };
        // Both per-message flags are legal, even within one HTTP/2 DATA frame.
        let pair = [frame(cancel.clone(), None), frame(cancel, Some(codec))].concat();
        tx.send(Ok(pair.into())).await.unwrap();
        for _ in 0..2 {
            assert_eq!(
                next(&mut stream).await.unwrap().status,
                SchedulerToFrontendStatus::OK as i32
            );
        }
        drop(tx);
        assert!(next(&mut stream).await.is_none());
    }
}

#[tokio::test]
async fn querier_service_limits_decoded_message_size() {
    let test = support::setup_scheduler(None, |_| {}).await;
    let cfg = mimir_config::ServerConfig {
        grpc_server_max_recv_msg_size: 128,
        ..Default::default()
    };
    for codec in ["s2", "snappy"] {
        let svc = mimir_scheduler::grpc::querier_server_with_config(test.scheduler.clone(), &cfg);
        let data = frame(
            NotifyQuerierShutdownRequest {
                querier_id: "q".repeat(256),
            },
            Some(codec),
        );
        assert!(data.len() < 128);
        let res = svc
            .oneshot(grpc_request(
                "/schedulerpb.SchedulerForQuerier/NotifyQuerierShutdown",
                codec,
                Body::from(data),
            ))
            .await
            .unwrap();
        assert_eq!(
            tonic::Status::from_header_map(res.headers())
                .unwrap()
                .code(),
            tonic::Code::ResourceExhausted
        );
    }
}
