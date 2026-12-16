//! Ported from github.com/grafana/mimir/pkg/querier/store_gateway_client.go: the store-gateway
//! client dials with `querier.store_gateway_client` (`grpcclient.Config.DialOption`), so
//! `grpc_compression` and the message size limits apply to every call.

use std::sync::Arc;
use std::task::{Context, Poll};

use mimir_common::grpc_compression::GrpcCompressionEchoService;
use mimir_proto::ringpb::InstanceDesc;
use mimir_proto::storegatewaypb::store_gateway_server::{StoreGateway, StoreGatewayServer};
use mimir_proto::storepb::{
    LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
    SearchLabelNamesRequest, SearchLabelValuesRequest, SearchResultBatch, SeriesRequest,
    SeriesResponse,
};
use mimir_querier::store_gateway_client::{
    new_store_gateway_client_factory, StoreGatewayRequestContext,
};
use parking_lot::Mutex;
use tonic::{Request, Response, Status};

const MIB: usize = 1 << 20;

type SeriesStream = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<SeriesResponse, Status>> + Send + 'static>,
>;
type SearchStream = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<SearchResultBatch, Status>> + Send + 'static>,
>;

struct BigLabelValues;

#[tonic::async_trait]
impl StoreGateway for BigLabelValues {
    type SeriesStream = SeriesStream;
    type SearchLabelNamesStream = SearchStream;
    type SearchLabelValuesStream = SearchStream;

    async fn series(
        &self,
        _request: Request<SeriesRequest>,
    ) -> Result<Response<Self::SeriesStream>, Status> {
        Ok(Response::new(Box::pin(tokio_stream::empty())))
    }

    async fn label_names(
        &self,
        _request: Request<LabelNamesRequest>,
    ) -> Result<Response<LabelNamesResponse>, Status> {
        Ok(Response::new(LabelNamesResponse::default()))
    }

    async fn label_values(
        &self,
        _request: Request<LabelValuesRequest>,
    ) -> Result<Response<LabelValuesResponse>, Status> {
        Ok(Response::new(LabelValuesResponse {
            values: vec!["mimir-tsdb".repeat(6 * MIB / 10)],
            ..Default::default()
        }))
    }

    async fn search_label_names(
        &self,
        _request: Request<SearchLabelNamesRequest>,
    ) -> Result<Response<Self::SearchLabelNamesStream>, Status> {
        Err(Status::unimplemented(
            "method SearchLabelNames not implemented",
        ))
    }

    async fn search_label_values(
        &self,
        _request: Request<SearchLabelValuesRequest>,
    ) -> Result<Response<Self::SearchLabelValuesStream>, Status> {
        Err(Status::unimplemented(
            "method SearchLabelValues not implemented",
        ))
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

async fn serve(seen: Arc<Mutex<Vec<Option<String>>>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc = RecordEncoding {
        inner: GrpcCompressionEchoService::new_with_limits(
            StoreGatewayServer::new(BigLabelValues)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
            100 * MIB,
            100 * MIB,
        ),
        seen,
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    addr.to_string()
}

fn instance(addr: &str) -> InstanceDesc {
    InstanceDesc {
        addr: addr.to_string(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_gateway_client_uses_configured_compression_and_receive_limit() {
    for compression in ["", "gzip", "snappy", "s2"] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let addr = serve(Arc::clone(&seen)).await;
        let registry = prometheus::Registry::new();
        let factory = new_store_gateway_client_factory(
            mimir_proto::grpcclient::Config {
                grpc_compression: compression.to_string(),
                ..Default::default()
            },
            Some(&registry),
            None,
        );
        let client = factory.from_instance(&instance(&addr)).unwrap();
        let resp = client
            .label_values(
                LabelValuesRequest::default(),
                StoreGatewayRequestContext::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("{compression:?}: {e:?}"));
        assert_eq!(resp.values[0].len(), 6 * MIB / 10 * 10, "{compression:?}");
        let want = (!compression.is_empty()).then(|| compression.to_string());
        assert_eq!(*seen.lock(), vec![want], "{compression:?}");
        let transferred: f64 = registry
            .gather()
            .iter()
            .filter(|m| m.get_name() == "cortex_storegateway_client_transferred_bytes_total")
            .flat_map(|m| m.get_metric().iter().map(|m| m.get_counter().get_value()))
            .sum();
        if compression.is_empty() {
            assert!(transferred > (6 * MIB) as f64, "{transferred}");
        } else {
            assert!(
                transferred < MIB as f64,
                "{compression:?}: wire bytes {transferred}"
            );
        }

        let small = new_store_gateway_client_factory(
            mimir_proto::grpcclient::Config {
                grpc_compression: compression.to_string(),
                max_recv_msg_size: MIB,
                ..Default::default()
            },
            None,
            None,
        );
        let err = small
            .from_instance(&instance(&addr))
            .unwrap()
            .label_values(
                LabelValuesRequest::default(),
                StoreGatewayRequestContext::default(),
            )
            .await
            .expect_err("response above max_recv_msg_size");
        assert_eq!(
            err.code(),
            tonic::Code::ResourceExhausted,
            "{compression:?}: {err:?}"
        );
        assert!(
            err.message().contains("larger than max"),
            "{compression:?}: {}",
            err.message()
        );
    }
}
