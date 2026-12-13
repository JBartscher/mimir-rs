#![allow(warnings)]

//! Ported tests for pkg/querier/store_gateway_client.go.

use std::net::SocketAddr;

use mimir_proto::ringpb::InstanceDesc;
use mimir_proto::storegatewaypb::store_gateway_server::{StoreGateway, StoreGatewayServer};
use mimir_proto::storepb::{
    LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
    SearchLabelNamesRequest, SearchLabelValuesRequest, SearchResultBatch, SeriesRequest,
    SeriesResponse,
};
use mimir_querier::store_gateway_client::{
    new_store_gateway_client_factory, StoreGatewayRequestContext, CLIENT_REQUEST_DURATION_METRIC,
    CLIENT_TRANSFERRED_BYTES_METRIC,
};
use prometheus::proto::MetricType;
use prometheus::Registry;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

struct MockStoreGateway;

type SeriesStream = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<SeriesResponse, Status>> + Send + 'static>,
>;
type SearchStream = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<SearchResultBatch, Status>> + Send + 'static>,
>;

#[tonic::async_trait]
impl StoreGateway for MockStoreGateway {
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
        Ok(Response::new(LabelValuesResponse::default()))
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

async fn start_server() -> (SocketAddr, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(StoreGatewayServer::new(MockStoreGateway))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    (addr, shutdown_tx)
}

// Upstream: pkg/querier/store_gateway_client_test.go::Test_newStoreGatewayClientFactory
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_new_store_gateway_client_factory() {
    let (addr, shutdown) = start_server().await;
    let registry = Registry::new();
    let factory = new_store_gateway_client_factory(
        mimir_proto::grpcclient::Config::default(),
        Some(&registry),
        None,
    );

    for _ in 0..2 {
        let client = factory
            .from_instance(&InstanceDesc {
                addr: addr.to_string(),
                ..Default::default()
            })
            .unwrap();
        let response = client
            .series(SeriesRequest::default(), StoreGatewayRequestContext::default())
            .await
            .unwrap();
        assert!(response.into_inner().message().await.unwrap().is_none());
        drop(client);
    }

    let metrics = registry.gather();
    assert_eq!(metrics.len(), 2, "{metrics:?}");
    assert_eq!(metrics[0].get_name(), CLIENT_REQUEST_DURATION_METRIC);
    assert_eq!(metrics[0].get_field_type(), MetricType::HISTOGRAM);
    assert_eq!(metrics[0].get_metric().len(), 1);
    assert_eq!(
        metrics[0].get_metric()[0]
            .get_histogram()
            .get_sample_count(),
        2
    );

    assert_eq!(metrics[1].get_name(), CLIENT_TRANSFERRED_BYTES_METRIC);
    assert_eq!(metrics[1].get_field_type(), MetricType::COUNTER);
    assert_eq!(metrics[1].get_metric().len(), 1);
    assert!(metrics[1].get_metric()[0].get_counter().get_value() > 0.0);

    let _ = shutdown.send(());
}
