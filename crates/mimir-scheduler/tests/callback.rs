#![allow(clippy::unwrap_used)]
//! Error callback regressions for pkg/scheduler/scheduler.go and dskit/middleware/grpc_cluster.go.
#![allow(dead_code, unused_imports)]
mod support;
use mimir_proto::{
    frontendv2pb::{
        frontend_for_querier_server::{FrontendForQuerier, FrontendForQuerierServer},
        QueryResultRequest, QueryResultResponse, QueryResultStreamRequest,
    },
    grpcutilpb,
};
use std::{sync::Arc, time::Duration};
use support::*;
use tonic::{Request, Response, Status};

struct Callback(tokio::sync::mpsc::UnboundedSender<u64>);
#[async_trait::async_trait]
impl FrontendForQuerier for Callback {
    async fn query_result(
        &self,
        req: Request<QueryResultRequest>,
    ) -> Result<Response<QueryResultResponse>, Status> {
        let label = req
            .metadata()
            .get("x-cluster")
            .and_then(|x| x.to_str().ok());
        if label != Some("blue") || req.get_ref().query_id == 3 {
            return Err(grpcutilpb::status_with_grpcutil_error_details(
                tonic::Code::FailedPrecondition,
                "cluster mismatch",
                &grpcutilpb::ErrorDetails {
                    cause: grpcutilpb::ErrorCause::WrongClusterValidationLabel as i32,
                },
            ));
        }
        assert_eq!(req.metadata().get("x-scope-orgid").unwrap(), "test");
        let id = req.into_inner().query_id;
        self.0.send(id).unwrap();
        match id {
            1 => tokio::time::sleep(Duration::from_millis(1250)).await,
            2 => std::future::pending::<()>().await,
            _ => (),
        }
        Ok(Response::new(QueryResultResponse {}))
    }
    async fn query_result_stream(
        &self,
        req: Request<tonic::Streaming<QueryResultStreamRequest>>,
    ) -> Result<Response<QueryResultResponse>, Status> {
        assert!(req.metadata().get("x-cluster").is_none());
        assert!(req.into_inner().message().await?.is_some());
        Ok(Response::new(QueryResultResponse {}))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn labelled_unary_callbacks_follow_query_lifetime_and_classify_wrong_cluster() {
    let registry = Arc::new(prometheus::Registry::new());
    let test = setup_scheduler(Some(registry.clone()), |c| {
        c.grpc_client_config.cluster_validation_label = "blue".into()
    })
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(FrontendForQuerierServer::new(Callback(tx)))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let (mut frontend, _) = init_frontend_loop(&test, &address).await;
    for id in 1..=4 {
        let msg = enqueue_message(id, "test", Default::default());
        assert_eq!(send_frontend_message(&mut frontend, msg).await.status, 0);
        let mut req = pending_request_from(&test.scheduler, &address, id);
        if id == 4 {
            req.http_request = None;
            req.protobuf_request = Some(Default::default());
        }
        let ctx = req.ctx.clone();
        let call = test
            .scheduler
            .forward_error_to_frontend_for_test(&ctx, &req, "querier failed");
        tokio::pin!(call);
        if id <= 2 {
            tokio::select! { result=rx.recv()=>assert_eq!(result,Some(id)), _=&mut call=>panic!("callback ended before reaching frontend") };
        }
        if id == 2 {
            ctx.cancel_frontend_disconnected();
        }
        tokio::time::timeout(Duration::from_secs(4), call)
            .await
            .unwrap();
    }
    let outcome = |name| {
        metric_value(
            &registry,
            "cortex_query_scheduler_frontend_error_forwards_total",
            &[("outcome", name)],
        )
    };
    assert_eq!(outcome("success"), 2.0);
    assert_eq!(outcome("frontend_disconnected"), 1.0);
    assert_eq!(outcome("other"), 1.0);
    assert_eq!(
        metric_value(
            &registry,
            "cortex_client_invalid_cluster_validation_label_requests_total",
            &[("method", "/frontendv2pb.FrontendForQuerier/QueryResult")]
        ),
        1.0
    );
    task.abort();
}
