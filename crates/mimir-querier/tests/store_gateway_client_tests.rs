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
            .series(
                SeriesRequest::default(),
                StoreGatewayRequestContext::default(),
            )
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_store_gateway_client_sends_cluster_validation_label_on_label_names_and_label_values()
{
    use std::sync::{Arc, Mutex};

    struct CapturingStoreGateway {
        label_names_cluster: Arc<Mutex<Option<String>>>,
        label_values_cluster: Arc<Mutex<Option<String>>>,
        reject_wrong_cluster: bool,
    }

    #[tonic::async_trait]
    impl StoreGateway for CapturingStoreGateway {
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
            request: Request<LabelNamesRequest>,
        ) -> Result<Response<LabelNamesResponse>, Status> {
            let header = request
                .metadata()
                .get("x-cluster")
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            *self.label_names_cluster.lock().unwrap() = header;
            if self.reject_wrong_cluster {
                let detail = mimir_proto::grpcutilpb::pack_any(
                    mimir_proto::grpcutilpb::GRPCUTIL_ERROR_DETAILS_TYPE_URL,
                    &mimir_proto::grpcutilpb::ErrorDetails {
                        cause: mimir_proto::grpcutilpb::ErrorCause::WrongClusterValidationLabel
                            as i32,
                    },
                );
                let err = mimir_proto::grpcutilpb::status_with_details(
                    tonic::Code::FailedPrecondition,
                    "wrong cluster label",
                    vec![detail],
                );
                return Err(err);
            }
            Ok(Response::new(LabelNamesResponse::default()))
        }

        async fn label_values(
            &self,
            request: Request<LabelValuesRequest>,
        ) -> Result<Response<LabelValuesResponse>, Status> {
            let header = request
                .metadata()
                .get("x-cluster")
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            *self.label_values_cluster.lock().unwrap() = header;
            if self.reject_wrong_cluster {
                let detail = mimir_proto::grpcutilpb::pack_any(
                    mimir_proto::grpcutilpb::GRPCUTIL_ERROR_DETAILS_TYPE_URL,
                    &mimir_proto::grpcutilpb::ErrorDetails {
                        cause: mimir_proto::grpcutilpb::ErrorCause::WrongClusterValidationLabel
                            as i32,
                    },
                );
                let err = mimir_proto::grpcutilpb::status_with_details(
                    tonic::Code::FailedPrecondition,
                    "wrong cluster label",
                    vec![detail],
                );
                return Err(err);
            }
            Ok(Response::new(LabelValuesResponse::default()))
        }

        async fn search_label_names(
            &self,
            _request: Request<SearchLabelNamesRequest>,
        ) -> Result<Response<Self::SearchLabelNamesStream>, Status> {
            Err(Status::unimplemented("unimplemented"))
        }

        async fn search_label_values(
            &self,
            _request: Request<SearchLabelValuesRequest>,
        ) -> Result<Response<Self::SearchLabelValuesStream>, Status> {
            Err(Status::unimplemented("unimplemented"))
        }
    }

    // 1. Happy path: verify x-cluster metadata header is sent on both LabelNames and LabelValues.
    let label_names_cluster = Arc::new(Mutex::new(None));
    let label_values_cluster = Arc::new(Mutex::new(None));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let svc = CapturingStoreGateway {
        label_names_cluster: Arc::clone(&label_names_cluster),
        label_values_cluster: Arc::clone(&label_values_cluster),
        reject_wrong_cluster: false,
    };
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(StoreGatewayServer::new(svc))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    let registry = Registry::new();
    let mut grpc_cfg = mimir_proto::grpcclient::Config::default();
    grpc_cfg.cluster_validation_label = "cluster-alpha".to_string();
    let factory = new_store_gateway_client_factory(grpc_cfg.clone(), Some(&registry), None);
    let client = factory
        .from_instance(&InstanceDesc {
            addr: addr.to_string(),
            ..Default::default()
        })
        .unwrap();

    client
        .label_names(
            LabelNamesRequest::default(),
            StoreGatewayRequestContext {
                tenant_id: Some("tenant-a".to_string()),
                bucket_index_updated_at: None,
                cancellation: None,
            },
        )
        .await
        .unwrap();
    client
        .label_values(
            LabelValuesRequest::default(),
            StoreGatewayRequestContext {
                tenant_id: Some("tenant-a".to_string()),
                bucket_index_updated_at: None,
                cancellation: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(
        label_names_cluster.lock().unwrap().as_deref(),
        Some("cluster-alpha")
    );
    assert_eq!(
        label_values_cluster.lock().unwrap().as_deref(),
        Some("cluster-alpha")
    );
    let _ = shutdown_tx.send(());

    // 2. Rejection path: verify WrongClusterValidationLabel translates to Internal and increments counter.
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let (shutdown_tx2, shutdown_rx2) = oneshot::channel::<()>();
    let svc2 = CapturingStoreGateway {
        label_names_cluster: Arc::new(Mutex::new(None)),
        label_values_cluster: Arc::new(Mutex::new(None)),
        reject_wrong_cluster: true,
    };
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(StoreGatewayServer::new(svc2))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener2), async {
                let _ = shutdown_rx2.await;
            })
            .await;
    });

    let client2 = factory
        .from_instance(&InstanceDesc {
            addr: addr2.to_string(),
            ..Default::default()
        })
        .unwrap();

    let err_names = client2
        .label_names(
            LabelNamesRequest::default(),
            StoreGatewayRequestContext::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err_names.code(), tonic::Code::Internal);
    assert!(err_names
        .message()
        .contains("request rejected by the server"));

    let err_values = client2
        .label_values(
            LabelValuesRequest::default(),
            StoreGatewayRequestContext::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err_values.code(), tonic::Code::Internal);
    assert!(err_values
        .message()
        .contains("request rejected by the server"));

    assert_eq!(
        factory
            .invalid_cluster_validation
            .counter
            .with_label_values(&["/gatewaypb.StoreGateway/LabelNames"])
            .get(),
        1.0
    );
    assert_eq!(
        factory
            .invalid_cluster_validation
            .counter
            .with_label_values(&["/gatewaypb.StoreGateway/LabelValues"])
            .get(),
        1.0
    );
    let _ = shutdown_tx2.send(());
}

struct HangingStoreGateway;

#[tonic::async_trait]
impl StoreGateway for HangingStoreGateway {
    type SeriesStream = SeriesStream;
    type SearchLabelNamesStream = SearchStream;
    type SearchLabelValuesStream = SearchStream;

    async fn series(
        &self,
        _request: Request<SeriesRequest>,
    ) -> Result<Response<Self::SeriesStream>, Status> {
        std::future::pending().await
    }

    async fn label_names(
        &self,
        _request: Request<LabelNamesRequest>,
    ) -> Result<Response<LabelNamesResponse>, Status> {
        std::future::pending().await
    }

    async fn label_values(
        &self,
        _request: Request<LabelValuesRequest>,
    ) -> Result<Response<LabelValuesResponse>, Status> {
        std::future::pending().await
    }

    async fn search_label_names(
        &self,
        _request: Request<SearchLabelNamesRequest>,
    ) -> Result<Response<Self::SearchLabelNamesStream>, Status> {
        std::future::pending().await
    }

    async fn search_label_values(
        &self,
        _request: Request<SearchLabelValuesRequest>,
    ) -> Result<Response<Self::SearchLabelValuesStream>, Status> {
        std::future::pending().await
    }
}

fn request_count(registry: &Registry, operation: &str, status_code: &str) -> u64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.get_name() == CLIENT_REQUEST_DURATION_METRIC)
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            let label = |name: &str| {
                metric
                    .get_label()
                    .iter()
                    .find(|l| l.get_name() == name)
                    .map(|l| l.get_value().to_string())
                    .unwrap_or_default()
            };
            label("operation") == operation && label("status_code") == status_code
        })
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_a_pending_request_records_cancel_for_every_operation() {
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(StoreGatewayServer::new(HangingStoreGateway))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let registry = Registry::new();
    let factory = new_store_gateway_client_factory(
        mimir_proto::grpcclient::Config::default(),
        Some(&registry),
        None,
    );
    let client = factory
        .from_instance(&InstanceDesc {
            addr: addr.to_string(),
            ..Default::default()
        })
        .unwrap();
    let wait = Duration::from_millis(200);
    let ctx = StoreGatewayRequestContext::default;

    assert!(tokio::time::timeout(
        wait,
        client.label_names(LabelNamesRequest::default(), ctx())
    )
    .await
    .is_err());
    assert!(tokio::time::timeout(
        wait,
        client.label_values(LabelValuesRequest::default(), ctx())
    )
    .await
    .is_err());
    assert!(tokio::time::timeout(
        wait,
        client.search_label_names_with_metrics(SearchLabelNamesRequest::default(), ctx())
    )
    .await
    .is_err());
    assert!(tokio::time::timeout(
        wait,
        client.search_label_values_with_metrics(SearchLabelValuesRequest::default(), ctx())
    )
    .await
    .is_err());
    assert!(tokio::time::timeout(
        wait,
        client.series_with_metrics(SeriesRequest::default(), ctx())
    )
    .await
    .is_err());

    for operation in [
        "/gatewaypb.StoreGateway/LabelNames",
        "/gatewaypb.StoreGateway/LabelValues",
        "/gatewaypb.StoreGateway/SearchLabelNames",
        "/gatewaypb.StoreGateway/SearchLabelValues",
        "/gatewaypb.StoreGateway/Series",
    ] {
        assert_eq!(
            request_count(&registry, operation, "cancel"),
            1,
            "{operation}"
        );
    }
}
