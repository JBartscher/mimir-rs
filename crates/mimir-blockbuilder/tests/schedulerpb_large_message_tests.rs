//! The block-builder scheduler client must honour the configured message size limits instead of
//! tonic's 4 MiB default.

use std::sync::Arc;

use mimir_blockbuilder::schedulerpb::{
    AssignJobRequest, AssignJobResponse, BlockBuilderSchedulerClient,
    BlockBuilderSchedulerGrpcServer, BlockBuilderSchedulerServer, JobKey, JobSpec,
    UpdateJobRequest, UpdateJobResponse,
};

const PAYLOAD: usize = 5 << 20;

struct LargeResponseScheduler;

#[async_trait::async_trait]
impl BlockBuilderSchedulerServer for LargeResponseScheduler {
    async fn assign_job(
        &self,
        _request: tonic::Request<AssignJobRequest>,
    ) -> Result<tonic::Response<AssignJobResponse>, tonic::Status> {
        Ok(tonic::Response::new(AssignJobResponse {
            key: Some(JobKey {
                id: "job".into(),
                epoch: 1,
            }),
            spec: Some(JobSpec {
                topic: "t".repeat(PAYLOAD),
                ..Default::default()
            }),
        }))
    }

    async fn update_job(
        &self,
        _request: tonic::Request<UpdateJobRequest>,
    ) -> Result<tonic::Response<UpdateJobResponse>, tonic::Status> {
        Ok(tonic::Response::new(UpdateJobResponse {}))
    }
}

async fn serve() -> tonic::transport::Channel {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(BlockBuilderSchedulerGrpcServer::from_arc(Arc::new(
                LargeResponseScheduler,
            )))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

#[tokio::test]
async fn rpc_client_enforces_tls_policy_over_the_wire() {
    use mimir_blockbuilder::blockbuilder::blockbuilder::SchedulerRpcClient;
    use mimir_blockbuilder::schedulerpb::SchedulerServiceClient;

    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../mimir-common/tests/testdata/grpc_tls/"
    );
    let identity = tonic::transport::Identity::from_pem(
        std::fs::read(format!("{dir}srv.pem")).unwrap(),
        std::fs::read(format!("{dir}srv.key")).unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .tls_config(tonic::transport::ServerTlsConfig::new().identity(identity))
            .unwrap()
            .add_service(BlockBuilderSchedulerGrpcServer::from_arc(Arc::new(
                LargeResponseScheduler,
            )))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let client = |ca: &str, skip_verify: bool| {
        SchedulerRpcClient::with_settings(
            addr.to_string(),
            mimir_common::grpc::GrpcClientSettings {
                tls_enabled: true,
                tls_ca_path: format!("{dir}{ca}"),
                tls_insecure_skip_verify: skip_verify,
                ..Default::default()
            },
            String::new(),
        )
    };
    let resp = client("ca_a.pem", false)
        .assign_job(AssignJobRequest {
            worker_id: "w".into(),
        })
        .await
        .expect("trusted CA, >4 MiB response");
    assert_eq!(resp.spec.unwrap().topic.len(), PAYLOAD);
    client("ca_b.pem", false)
        .assign_job(AssignJobRequest {
            worker_id: "w".into(),
        })
        .await
        .expect_err("untrusted CA must be rejected");
    client("ca_b.pem", true)
        .assign_job(AssignJobRequest {
            worker_id: "w".into(),
        })
        .await
        .expect("insecure_skip_verify");
}

#[tokio::test]
async fn client_accepts_responses_larger_than_tonic_default_limit() {
    let mut client = BlockBuilderSchedulerClient::new(serve().await);
    let resp = client
        .assign_job(AssignJobRequest {
            worker_id: "w".into(),
        })
        .await
        .expect("a >4 MiB response must be accepted with the default 100 MiB limit");
    assert_eq!(resp.spec.unwrap().topic.len(), PAYLOAD);
}

#[tokio::test]
async fn client_enforces_configured_receive_limit() {
    let mut client =
        BlockBuilderSchedulerClient::new(serve().await).with_max_message_sizes(1 << 20, 1 << 20);
    let err = client
        .assign_job(AssignJobRequest {
            worker_id: "w".into(),
        })
        .await
        .expect_err("response above the configured limit must be rejected");
    assert_eq!(err.code(), tonic::Code::OutOfRange, "{err}");
}

#[tokio::test]
async fn client_enforces_configured_send_limit() {
    let mut client =
        BlockBuilderSchedulerClient::new(serve().await).with_max_message_sizes(usize::MAX, 1 << 20);
    let request = UpdateJobRequest {
        spec: Some(JobSpec {
            topic: "t".repeat(2 << 20),
            ..Default::default()
        }),
        ..Default::default()
    };
    client
        .update_job(request.clone())
        .await
        .expect_err("request above the configured send limit must be rejected");

    let mut client = BlockBuilderSchedulerClient::new(serve().await);
    client
        .update_job(request)
        .await
        .expect("request within the default limit must be accepted");
}
