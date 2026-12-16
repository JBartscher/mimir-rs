#![allow(clippy::unwrap_used)]
//! Integration regressions for PR #72 distributor / alertmanager / gRPC / memberlist wiring.

use std::sync::Arc;

use axum::Router;
use mimir_alertmanager::alertmanagerpb::alertmanager_client::AlertmanagerClient;
use mimir_alertmanager::alertmanagerpb::alertmanager_server::{Alertmanager, AlertmanagerServer};
use mimir_alertmanager::alertmanagerpb::{
    HttpRequest, HttpResponse, ReadStateRequest, ReadStateResponse, ReadStateStatus,
    UpdateStateResponse,
};
use mimir_cmd::server::Server;
use mimir_common::logging::{LogFormat, LogLevel, LogSink};
use mimir_config::ServerConfig;
use mimir_distributor::distributorpb::{Distributor, DistributorServer};
use mimir_proto::cortexpb::{WriteRequest, WriteResponse};
use parking_lot::Mutex;
use prometheus::Registry;

#[derive(Clone, Default)]
struct CaptureDistributor {
    seen_orgs: Arc<Mutex<Vec<Option<String>>>>,
}

#[async_trait::async_trait]
impl Distributor for CaptureDistributor {
    async fn push(
        &self,
        request: tonic::Request<WriteRequest>,
    ) -> Result<tonic::Response<WriteResponse>, tonic::Status> {
        let org = request
            .metadata()
            .get("x-scope-orgid")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        self.seen_orgs.lock().push(org);
        Ok(tonic::Response::new(WriteResponse {}))
    }
}

#[derive(Clone, Default)]
struct CaptureAlertmanager {
    seen_orgs: Arc<Mutex<Vec<Option<String>>>>,
}

#[tonic::async_trait]
impl Alertmanager for CaptureAlertmanager {
    async fn handle_request(
        &self,
        _: tonic::Request<HttpRequest>,
    ) -> Result<tonic::Response<HttpResponse>, tonic::Status> {
        Ok(tonic::Response::new(HttpResponse::default()))
    }

    async fn update_state(
        &self,
        _: tonic::Request<mimir_alertmanager::clusterpb::Part>,
    ) -> Result<tonic::Response<UpdateStateResponse>, tonic::Status> {
        Ok(tonic::Response::new(UpdateStateResponse::default()))
    }

    async fn read_state(
        &self,
        request: tonic::Request<ReadStateRequest>,
    ) -> Result<tonic::Response<ReadStateResponse>, tonic::Status> {
        let org = request
            .metadata()
            .get("x-scope-orgid")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        self.seen_orgs.lock().push(org);
        Ok(tonic::Response::new(ReadStateResponse {
            status: ReadStateStatus::ReadOk as i32,
            error: String::new(),
            state: None,
        }))
    }
}

#[tokio::test]
async fn grpc_server_no_auth_injects_no_auth_tenant_over_tcp_for_all_services() {
    let scfg = ServerConfig {
        http_listen_address: "127.0.0.1".to_string(),
        http_listen_port: 0,
        grpc_listen_address: "127.0.0.1".to_string(),
        grpc_listen_port: 0,
        ..Default::default()
    };

    let reg = Registry::new();
    let logger = Arc::new(LogSink::new(
        LogFormat::Logfmt,
        LogLevel::Error,
        Box::new(std::io::sink()),
    ));
    let mut server = Server::new(&scfg, &reg, logger).unwrap();
    server.set_grpc_multitenancy(false, "no-auth-user");
    let addr = server.grpc_addr().unwrap();

    let dist = CaptureDistributor::default();
    let dist_orgs = Arc::clone(&dist.seen_orgs);
    let am = CaptureAlertmanager::default();
    let am_orgs = Arc::clone(&am.seen_orgs);

    let routes = tonic::service::Routes::new(DistributorServer::new(dist))
        .add_service(AlertmanagerServer::new(am));
    let running = server.start(Router::new(), routes).unwrap();

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    // 1. Alertmanager ReadState: omitted x-scope-orgid -> injected as no-auth-user.
    let mut am_client = AlertmanagerClient::new(channel.clone());
    am_client
        .read_state(tonic::Request::new(ReadStateRequest {}))
        .await
        .unwrap();

    // 2. Alertmanager ReadState: spoofed x-scope-orgid -> overwritten with no-auth-user.
    let mut spoofed = tonic::Request::new(ReadStateRequest {});
    spoofed
        .metadata_mut()
        .insert("x-scope-orgid", "spoofed-org".parse().unwrap());
    am_client.read_state(spoofed).await.unwrap();

    assert_eq!(
        *am_orgs.lock(),
        vec![
            Some("no-auth-user".to_string()),
            Some("no-auth-user".to_string()),
        ]
    );

    // 3. Distributor Push: omitted and spoofed x-scope-orgid both resolve to no-auth-user.
    let mut grpc = tonic::client::Grpc::new(channel);
    let codec = tonic::codec::ProstCodec::<WriteRequest, WriteResponse>::default();
    grpc.ready().await.unwrap();
    grpc.unary(
        tonic::Request::new(WriteRequest::default()),
        http::uri::PathAndQuery::from_static("/distributor.Distributor/Push"),
        codec.clone(),
    )
    .await
    .unwrap();

    let mut spoofed_push = tonic::Request::new(WriteRequest::default());
    spoofed_push
        .metadata_mut()
        .insert("x-scope-orgid", "evil-org".parse().unwrap());
    grpc.ready().await.unwrap();
    grpc.unary(
        spoofed_push,
        http::uri::PathAndQuery::from_static("/distributor.Distributor/Push"),
        codec,
    )
    .await
    .unwrap();

    assert_eq!(
        *dist_orgs.lock(),
        vec![
            Some("no-auth-user".to_string()),
            Some("no-auth-user".to_string()),
        ]
    );

    running.shutdown().await;
}
