//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler.go (forwardErrorToFrontend):
//! the scheduler->frontend client uses query_scheduler.grpc_client_config.grpc_compression
//! (CustomCompressors: s2) like grpc-go's grpc.UseCompressor.
#![allow(dead_code, unused_imports)]
mod support;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use mimir_common::grpc_compression::GrpcCompressionEchoService;
use mimir_proto::frontendv2pb::frontend_for_querier_server::{
    FrontendForQuerier, FrontendForQuerierServer,
};
use mimir_proto::frontendv2pb::{
    QueryResultRequest, QueryResultResponse, QueryResultStreamRequest,
};
use parking_lot::Mutex;
use support::*;
use tonic::{Request, Response, Status};

struct Callback(tokio::sync::mpsc::UnboundedSender<(u64, i32, Vec<u8>)>);

#[async_trait::async_trait]
impl FrontendForQuerier for Callback {
    async fn query_result(
        &self,
        req: Request<QueryResultRequest>,
    ) -> Result<Response<QueryResultResponse>, Status> {
        let req = req.into_inner();
        let resp = req.http_response.unwrap_or_default();
        self.0
            .send((req.query_id, resp.code, resp.body.to_vec()))
            .unwrap();
        Ok(Response::new(QueryResultResponse {}))
    }

    async fn query_result_stream(
        &self,
        _req: Request<tonic::Streaming<QueryResultStreamRequest>>,
    ) -> Result<Response<QueryResultResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
}

#[derive(Clone)]
struct RecordEncoding<S> {
    inner: S,
    seen: Arc<Mutex<Vec<Option<String>>>>,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for RecordEncoding<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tower::Service<http::Request<tonic::body::BoxBody>> for RecordEncoding<S>
where
    S: tower::Service<http::Request<tonic::body::BoxBody>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        self.seen.lock().push(
            req.headers()
                .get("grpc-encoding")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string),
        );
        self.inner.call(req)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_forwarding_to_frontend_uses_configured_compression() {
    for compression in ["", "gzip", "snappy", "s2"] {
        let test = setup_scheduler(None, |c| {
            c.grpc_client_config.grpc_compression = compression.to_string();
        })
        .await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let svc = RecordEncoding {
            inner: GrpcCompressionEchoService::new_with_limits(
                FrontendForQuerierServer::new(Callback(tx)),
                100 << 20,
                100 << 20,
            ),
            seen: Arc::clone(&seen),
        };
        let task = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let (mut frontend, _) = init_frontend_loop(&test, &address).await;
        let msg = enqueue_message(1, "tenant-a", Default::default());
        assert_eq!(send_frontend_message(&mut frontend, msg).await.status, 0);
        let req = pending_request_from(&test.scheduler, &address, 1);
        let ctx = req.ctx.clone();
        let error = "querier failed ".repeat(64);
        tokio::time::timeout(
            Duration::from_secs(5),
            test.scheduler
                .forward_error_to_frontend_for_test(&ctx, &req, &error),
        )
        .await
        .unwrap();
        let (id, code, body) = rx.recv().await.unwrap();
        assert_eq!((id, code), (1, 500), "{compression:?}");
        assert_eq!(body, error.as_bytes(), "{compression:?}");
        let want = (!compression.is_empty()).then(|| compression.to_string());
        assert_eq!(*seen.lock(), vec![want], "{compression:?}");
        task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unregistered_compressor_fails_the_forward_call_like_grpc_go() {
    let test = setup_scheduler(None, |c| {
        c.grpc_client_config.grpc_compression = "zstd".to_string();
    })
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let svc = RecordEncoding {
        inner: FrontendForQuerierServer::new(Callback(tx)),
        seen: Arc::clone(&seen),
    };
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let (mut frontend, _) = init_frontend_loop(&test, &address).await;
    let msg = enqueue_message(1, "tenant-a", Default::default());
    assert_eq!(send_frontend_message(&mut frontend, msg).await.status, 0);
    let req = pending_request_from(&test.scheduler, &address, 1);
    let ctx = req.ctx.clone();
    tokio::time::timeout(
        Duration::from_secs(5),
        test.scheduler
            .forward_error_to_frontend_for_test(&ctx, &req, "querier failed"),
    )
    .await
    .unwrap();
    assert!(rx.try_recv().is_err());
    assert!(seen.lock().is_empty());
    task.abort();
}
