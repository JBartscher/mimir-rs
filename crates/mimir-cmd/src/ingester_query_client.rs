//! gRPC implementation of the distributor's ingester query client pool.
//!
//! Ported from pkg/ingester/client/ingester.go and the ingester client pool used by
//! pkg/distributor/query.go. One client per ingester address is cached and shared by
//! the read path.

use std::collections::HashMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use mimir_common::grpc::GrpcClientSettings;
use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_distributor::query::{
    IngesterClientPool, IngesterQueryClient, QueryError, ResponseStream,
};
use mimir_proto::client::streaming::QueryStreamClient;
use mimir_proto::ingesterpb::{
    self, ActiveSeriesRequest, ActiveSeriesResponse, ExemplarQueryRequest, ExemplarQueryResponse,
    LabelNamesAndValuesRequest, LabelNamesAndValuesResponse, LabelNamesRequest, LabelNamesResponse,
    LabelValuesCardinalityRequest, LabelValuesCardinalityResponse, LabelValuesRequest,
    LabelValuesResponse, MetricsForLabelMatchersRequest, MetricsForLabelMatchersResponse,
    MetricsMetadataRequest, MetricsMetadataResponse, QueryRequest, SearchResultBatch,
    UserStatsRequest, UserStatsResponse, UsersStatsResponse,
};
use mimir_proto::ringpb::InstanceDesc;
use mimir_ring::ring::replication_set_tracker::RingContext;
use mimir_querier::api::ReadConsistencyContext;
use tonic::transport::Channel;

pub(crate) const CLUSTER_VALIDATION_LABEL_MD_KEY: &str = "x-cluster";

fn request_with_user<T>(
    message: T,
    user: &str,
    ctx: &RingContext,
    cluster_label: &str,
) -> Result<tonic::Request<T>, QueryError> {
    let mut request = tonic::Request::new(message);
    let md = request.metadata_mut();
    if !user.is_empty() {
        let value = user
            .parse()
            .map_err(|e| QueryError::message(format!("invalid tenant metadata: {e}")))?;
        md.insert(LOWER_ORG_ID_HEADER_NAME, value);
    }
    if !cluster_label.is_empty() {
        let value = cluster_label
            .parse()
            .map_err(|e| QueryError::message(format!("invalid cluster validation label: {e}")))?;
        md.insert(CLUSTER_VALIDATION_LABEL_MD_KEY, value);
    }
    if let Some(consistency) = ctx.value::<ReadConsistencyContext, ReadConsistencyContext>() {
        let mut entries: Vec<_> = mimir_querier::api::client_metadata(&consistency).into_iter().collect();
        entries.sort();
        for (key, value) in entries {
            let key = tonic::metadata::MetadataKey::from_bytes(key.as_bytes())
                .map_err(|e| QueryError::message(format!("invalid read consistency metadata key: {e}")))?;
            let value = value
                .parse()
                .map_err(|e| QueryError::message(format!("invalid read consistency metadata: {e}")))?;
            md.append(key, value);
        }
    }
    Ok(request)
}

fn grpc_error(error: tonic::Status) -> QueryError {
    QueryError::from(error)
}

/// Awaits an RPC, dropping it (which cancels the HTTP/2 stream) as soon as `ctx` is done.
async fn until_done<T>(
    ctx: &RingContext,
    rpc: impl std::future::Future<Output = Result<T, tonic::Status>>,
) -> Result<T, QueryError> {
    tokio::select! {
        biased;
        _ = ctx.done() => Err(QueryError::canceled()),
        res = rpc => res.map_err(grpc_error),
    }
}

pub(crate) struct GrpcResponseStream<T> {
    inner: tonic::codec::Streaming<T>,
    ctx: RingContext,
}

impl<T: Send + 'static> ResponseStream<T> for GrpcResponseStream<T> {
    fn recv<'a>(&'a mut self) -> BoxFuture<'a, Result<Option<T>, QueryError>> {
        Box::pin(async move { until_done(&self.ctx, self.inner.message()).await })
    }
}

pub(crate) struct GrpcIngesterQueryClient {
    client: mimir_proto::ingesterpb::ingester_client::IngesterClient<
        crate::grpc::CustomCompressionChannel,
    >,
    cluster_label: String,
}

impl GrpcIngesterQueryClient {
    fn new(channel: Channel, settings: &GrpcClientSettings, cluster_label: String) -> Self {
        let channel = crate::grpc::CustomCompressionChannel::new(
            channel,
            &settings.grpc_compression,
            settings.max_recv_msg_size,
            settings.max_send_msg_size,
        );
        let client = mimir_proto::ingesterpb::ingester_client::IngesterClient::new(channel)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        Self {
            client,
            cluster_label,
        }
    }
}

impl IngesterQueryClient for GrpcIngesterQueryClient {
    fn query_stream<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a QueryRequest,
    ) -> BoxFuture<'a, Result<Box<dyn QueryStreamClient>, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            let response = until_done(ctx, client.query_stream(request))
                .await?
                .into_inner();
            Ok(Box::new(response) as Box<dyn QueryStreamClient>)
        })
    }

    fn query_exemplars<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ExemplarQueryRequest,
    ) -> BoxFuture<'a, Result<ExemplarQueryResponse, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            until_done(ctx, client.query_exemplars(request))
                .await
                .map(|r| r.into_inner())
        })
    }

    fn label_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesRequest,
    ) -> BoxFuture<'a, Result<LabelValuesResponse, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            until_done(ctx, client.label_values(request))
                .await
                .map(|r| r.into_inner())
        })
    }

    fn label_names<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesRequest,
    ) -> BoxFuture<'a, Result<LabelNamesResponse, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            until_done(ctx, client.label_names(request))
                .await
                .map(|r| r.into_inner())
        })
    }

    fn metrics_for_label_matchers<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a MetricsForLabelMatchersRequest,
    ) -> BoxFuture<'a, Result<MetricsForLabelMatchersResponse, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            until_done(ctx, client.metrics_for_label_matchers(request))
                .await
                .map(|r| r.into_inner())
        })
    }

    fn metrics_metadata<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a MetricsMetadataRequest,
    ) -> BoxFuture<'a, Result<MetricsMetadataResponse, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            until_done(ctx, client.metrics_metadata(request))
                .await
                .map(|r| r.into_inner())
        })
    }

    fn label_names_and_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesAndValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelNamesAndValuesResponse>>, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            let response = until_done(ctx, client.label_names_and_values(request))
                .await?
                .into_inner();
            Ok(Box::new(GrpcResponseStream {
                inner: response,
                ctx: ctx.clone(),
            }) as Box<dyn ResponseStream<_>>)
        })
    }

    fn label_values_cardinality<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesCardinalityRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelValuesCardinalityResponse>>, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            let response = until_done(ctx, client.label_values_cardinality(request))
                .await?
                .into_inner();
            Ok(Box::new(GrpcResponseStream {
                inner: response,
                ctx: ctx.clone(),
            }) as Box<dyn ResponseStream<_>>)
        })
    }

    fn active_series<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ActiveSeriesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ActiveSeriesResponse>>, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            let response = until_done(ctx, client.active_series(request))
                .await?
                .into_inner();
            Ok(Box::new(GrpcResponseStream {
                inner: response,
                ctx: ctx.clone(),
            }) as Box<dyn ResponseStream<_>>)
        })
    }

    fn search_label_names<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::SearchLabelNamesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<SearchResultBatch>>, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            let response = until_done(ctx, client.search_label_names(request))
                .await?
                .into_inner();
            Ok(Box::new(GrpcResponseStream {
                inner: response,
                ctx: ctx.clone(),
            }) as Box<dyn ResponseStream<_>>)
        })
    }

    fn search_label_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::SearchLabelValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<SearchResultBatch>>, QueryError>> {
        let request = request_with_user(req.clone(), user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            let response = until_done(ctx, client.search_label_values(request))
                .await?
                .into_inner();
            Ok(Box::new(GrpcResponseStream {
                inner: response,
                ctx: ctx.clone(),
            }) as Box<dyn ResponseStream<_>>)
        })
    }

    fn user_stats<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UserStatsResponse, QueryError>> {
        let request = request_with_user(*req, user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            until_done(ctx, client.user_stats(request))
                .await
                .map(|r| r.into_inner())
        })
    }

    fn all_user_stats<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UsersStatsResponse, QueryError>> {
        let request = request_with_user(*req, user_id, ctx, &self.cluster_label);
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = request?;
            until_done(ctx, client.all_user_stats(request))
                .await
                .map(|r| r.into_inner())
        })
    }
}

pub(crate) struct GrpcIngesterQueryPool {
    settings: GrpcClientSettings,
    cluster_label: String,
    clients: parking_lot::Mutex<HashMap<String, Arc<dyn IngesterQueryClient>>>,
}

/// `-ingester.client.*` (pkg/ingester/client/client.go `MakeIngesterClient`).
pub(crate) fn ingester_client_settings(
    cfg: &mimir_config::IngesterClientConfig,
) -> Result<(GrpcClientSettings, String), String> {
    let g = &cfg.grpc_client_config;
    g.validate().map_err(|e| e.to_string())?;
    let d = GrpcClientSettings::default();
    let settings = GrpcClientSettings {
        max_recv_msg_size: g.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: g.max_send_msg_size.max(0) as usize,
        grpc_compression: g.grpc_compression.clone(),
        initial_stream_window_size: g.initial_stream_window_size.0.min(u32::MAX as u64) as u32,
        initial_connection_window_size: g.initial_connection_window_size.0.min(u32::MAX as u64) as u32,
        tls_enabled: g.tls_enabled,
        tls_cert_path: g.tls_cert_path.clone(),
        tls_key_path: g.tls_key_path.clone(),
        tls_ca_path: g.tls_ca_path.clone(),
        tls_server_name: g.tls_server_name.clone(),
        tls_insecure_skip_verify: g.tls_insecure_skip_verify,
        tls_cipher_suites: g.tls_cipher_suites.clone(),
        tls_min_version: g.tls_min_version.clone(),
        connect_timeout: g.connect_timeout.as_std().unwrap_or(d.connect_timeout),
        keepalive_time: g.keepalive_time.as_std().unwrap_or(d.keepalive_time),
        keepalive_timeout: g.keepalive_timeout.as_std().unwrap_or(d.keepalive_timeout),
    };
    if settings.tls_enabled {
        settings.tls_client_config()?;
    }
    Ok((settings, g.cluster_validation.label.clone()))
}

impl GrpcIngesterQueryPool {
    pub(crate) fn new(cfg: &mimir_config::IngesterClientConfig) -> Result<Self, String> {
        let (settings, cluster_label) = ingester_client_settings(cfg)?;
        Ok(Self {
            settings,
            cluster_label,
            clients: parking_lot::Mutex::new(HashMap::new()),
        })
    }
}

impl IngesterClientPool for GrpcIngesterQueryPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, QueryError>> {
        let addr = instance.addr.clone();
        let existing = self.clients.lock().get(&addr).cloned();
        Box::pin(async move {
            if let Some(client) = existing {
                return Ok(client);
            }
            let channel = self
                .settings
                .connect(&addr)
                .map_err(QueryError::message)?
                .connect()
                .await
                .map_err(|e| QueryError::message(e.to_string()))?;
            let client: Arc<dyn IngesterQueryClient> = Arc::new(GrpcIngesterQueryClient::new(
                channel,
                &self.settings,
                self.cluster_label.clone(),
            ));
            self.clients.lock().insert(addr, Arc::clone(&client));
            Ok(client)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_metadata_carries_tenant_cluster_label_and_read_consistency() {
        let consistency = ReadConsistencyContext {
            level: Some("strong".to_string()),
            offsets: Some(mimir_querier::api::EncodedOffsets("0:12".to_string())),
            max_delay: None,
        };
        let ctx = RingContext::background().with_value::<ReadConsistencyContext, _>(consistency);
        let request = request_with_user(UserStatsRequest::default(), "team", &ctx, "prod").unwrap();
        let md = request.metadata();
        assert_eq!(md.get("x-scope-orgid").unwrap(), "team");
        assert_eq!(md.get("x-cluster").unwrap(), "prod");
        assert_eq!(md.get("__consistency_level__").unwrap(), "strong");
        assert_eq!(md.get("__consistency_offsets__").unwrap(), "0:12");

        let bare = request_with_user(UserStatsRequest::default(), "team", &RingContext::background(), "").unwrap();
        assert!(bare.metadata().get("x-cluster").is_none());
        assert!(bare.metadata().get("__consistency_level__").is_none());
    }

    #[test]
    fn grpc_errors_keep_their_status() {
        let err = grpc_error(tonic::Status::resource_exhausted("too busy"));
        let status = (&err as &(dyn std::error::Error + 'static))
            .source()
            .and_then(|s| s.downcast_ref::<tonic::Status>())
            .expect("status kept");
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(err.to_string(), "too busy");
    }

    #[test]
    fn ingester_client_settings_follow_ingester_client_config() {
        let mut cfg = mimir_config::IngesterClientConfig::default();
        cfg.grpc_client_config.tls_enabled = true;
        cfg.grpc_client_config.max_recv_msg_size = 777;
        cfg.grpc_client_config.grpc_compression = "gzip".to_string();
        cfg.grpc_client_config.cluster_validation.label = "prod".to_string();
        let (settings, label) = ingester_client_settings(&cfg).unwrap();
        assert!(settings.tls_enabled);
        assert_eq!(settings.max_recv_msg_size, 777);
        assert_eq!(settings.grpc_compression, "gzip");
        assert_eq!(label, "prod");
        assert!(settings.connect("ingester:9095").unwrap().uri().to_string().starts_with("https://"));

        for codec in ["snappy", "s2"] {
            cfg.grpc_client_config.grpc_compression = codec.to_string();
            let (settings, _) = ingester_client_settings(&cfg).unwrap();
            assert_eq!(settings.grpc_compression, codec);
        }
    }
}
