//! usage-tracker module (pkg/mimir/modules.go initUsageTrackerInstanceRing,
//! initUsageTrackerPartitionRing, initUsageTracker; pkg/api/api.go
//! RegisterUsageTracker*).

#![allow(clippy::field_reassign_with_default, clippy::type_complexity)]

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use axum::extract::{Path as AxumPath, RawQuery, Request, State as AxumState};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::{ManagedBasicService, Service};
use mimir_ring::kv::memberlist::gofmt::GoJson;
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::kv::multi::runtime_config_provider;
use mimir_ring::kv::{
    build_kv_client_with_multi_config_provider, registerer_with_kv_name, KvClient, Registerer,
};
use mimir_ring::partition_ring::{
    partition_ring_desc_codec, MultiPartitionInstanceRing, PartitionRingEditor,
    PartitionRingOptions, PartitionRingWatcher,
};
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_storage::bucket::BucketClient;
use mimir_storage::ingest::{
    KafkaCompression, KafkaReaderClient, KafkaWriterClient, KafkaWriterClientOptions,
};
use mimir_usagetracker::config::Config;
use mimir_usagetracker::partition_handler::{KafkaPartitionBroker, PartitionBroker};
use mimir_usagetracker::tracker::{new_instance_ring_client, new_partition_ring_watcher, UsageTracker};
use mimir_usagetracker::tracker_partition_ring::{
    PARTITION_RING_KEY as UT_PARTITION_RING_KEY,
};
use mimir_usagetracker::usagetrackerpb::{
    GetUsersCloseToLimitRequest, TrackSeriesBatchRequest,
};
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    add_module, extra_duration, extra_i64, extra_str, module_failure_listener, start_service,
};

/// Go `UsageTrackerInstanceRing` + `UsageTrackerPartitionRing` (whenever
/// `-usage-tracker.enabled` is set and a dependent module runs) and, only when the
/// `usage-tracker` target is selected, the `UsageTracker` itself.
pub(crate) struct UsageTrackerModule {
    pub tracker: Option<Arc<UsageTracker>>,
    pub service: Option<Arc<dyn Service>>,
    pub heartbeat_timeout: Duration,
    pub instance_ring: Arc<mimir_ring::ring::Ring>,
    pub instance_ring_service: Arc<ManagedBasicService>,
    pub partition_ring_watcher: Arc<PartitionRingWatcher>,
    pub partition_ring_service: Arc<ManagedBasicService>,
}

pub(crate) fn build_config(cfg: &mimir_config::MimirConfig) -> Config {
    let mut c = Config::default();
    c.enabled = true;
    c.partitions = extra_i64(cfg, &["usage_tracker", "partitions"], "usage-tracker.partitions", 64);
    c.partition_reconcile_interval = extra_duration(
        cfg,
        &["usage_tracker", "partition_reconcile_interval"],
        "usage-tracker.partition-reconcile-interval",
        Duration::from_secs(10),
    );
    c.lost_partitions_shutdown_grace_period = extra_duration(
        cfg,
        &["usage_tracker", "lost_partitions_shutdown_grace_period"],
        "usage-tracker.lost-partitions-shutdown-grace-period",
        Duration::from_secs(30),
    );
    c.max_partitions_to_create_per_reconcile = extra_i64(
        cfg,
        &["usage_tracker", "max_partitions_to_create_per_reconcile"],
        "usage-tracker.max-partitions-to-create-per-reconcile",
        1,
    );
    c.instance_ring.instance_id = extra_str(
        cfg,
        &["usage_tracker", "instance_ring", "instance_id"],
        "usage-tracker.instance-ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    c.instance_ring.instance_addr = extra_str(
        cfg,
        &["usage_tracker", "instance_ring", "instance_addr"],
        "usage-tracker.instance-ring.instance-addr",
        "",
    );
    c.instance_ring.instance_port = extra_i64(
        cfg,
        &["usage_tracker", "instance_ring", "instance_port"],
        "usage-tracker.instance-ring.instance-port",
        0,
    );
    c.instance_ring.instance_availability_zone = extra_str(
        cfg,
        &["usage_tracker", "instance_ring", "instance_availability_zone"],
        "usage-tracker.instance-ring.instance-availability-zone",
        "",
    );
    c.instance_ring.heartbeat_period = extra_duration(
        cfg,
        &["usage_tracker", "instance_ring", "heartbeat_period"],
        "usage-tracker.instance-ring.heartbeat-period",
        Duration::from_secs(15),
    );
    c.instance_ring.heartbeat_timeout = extra_duration(
        cfg,
        &["usage_tracker", "instance_ring", "heartbeat_timeout"],
        "usage-tracker.instance-ring.heartbeat-timeout",
        Duration::from_secs(60),
    );
    c.instance_ring.auto_forget_unhealthy_periods = extra_i64(
        cfg,
        &["usage_tracker", "auto_forget_unhealthy_periods"],
        "usage-tracker.auto-forget-unhealthy-periods",
        4,
    );
    c.instance_ring.listen_port = cfg.server.grpc_listen_port;
    c.instance_ring.kvstore = ring_kv_store(cfg, "instance_ring", "usage-tracker.instance-ring.");
    c.partition_ring.kvstore = ring_kv_store(cfg, "partition_ring", "usage-tracker.partition-ring.");
    c.events_storage_writer = usage_tracker_kafka(cfg, "events_storage_writer");
    c.events_storage_reader = usage_tracker_kafka(cfg, "events_storage_reader");
    c.snapshots_metadata_writer = usage_tracker_kafka(cfg, "snapshots_metadata_writer");
    c.snapshots_metadata_reader = usage_tracker_kafka(cfg, "snapshots_metadata_reader");
    c.snapshots_storage = mimir_config::BucketConfig {
        backend_cfg: cfg
            .extra_sections
            .get("usage_tracker")
            .and_then(|v| v.get("snapshots_storage"))
            .cloned()
            .and_then(|v| serde_yaml::from_value(v).ok())
            .unwrap_or_else(|| {
                let mut b = mimir_config::StorageBackendConfig::default();
                b.filesystem.dir = "usagetrackersnapshots".to_string();
                b
            }),
        storage_prefix: String::new(),
    };
    c
}

/// dskit `kv.Config.RegisterFlagsWithPrefix(<flags_prefix>, "collectors/")` of the usage-tracker
/// instance and partition rings (tracker_instance_ring.go, tracker_partition_ring.go).
fn ring_kv_store(
    cfg: &mimir_config::MimirConfig,
    ring: &str,
    flags_prefix: &str,
) -> mimir_config::ingester::KVStoreConfig {
    let mut kv = cfg
        .extra_sections
        .get("usage_tracker")
        .and_then(|v| v.get(ring))
        .and_then(|v| v.get("kvstore"))
        .cloned()
        .and_then(|v| serde_yaml::from_value::<mimir_config::ingester::KVStoreConfig>(v).ok())
        .unwrap_or_default();
    if let Some(v) = cfg.extra_cli_flag_value(&format!("{flags_prefix}store")) {
        kv.store = v.to_string();
    }
    if let Some(v) = cfg.extra_cli_flag_value(&format!("{flags_prefix}prefix")) {
        kv.prefix = v.to_string();
    }
    kv
}

fn usage_tracker_kafka(cfg: &mimir_config::MimirConfig, section: &str) -> mimir_config::KafkaConfig {
    cfg.extra_sections
        .get("usage_tracker")
        .and_then(|v| v.get(section))
        .cloned()
        .and_then(|v| serde_yaml::from_value(v).ok())
        .unwrap_or_else(|| cfg.ingest_storage.kafka.clone())
}

pub(crate) fn init_instance_ring(
    _cfg: &mimir_config::MimirConfig,
    ut_cfg: &Config,
    memberlist: Option<Arc<MemberlistKv>>,
    registry: &Registry,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
) -> Result<(Arc<mimir_ring::ring::Ring>, Arc<ManagedBasicService>, Arc<dyn KvClient>)> {
    let kv = build_kv_client_with_multi_config_provider(
        &ut_cfg.instance_ring.kvstore,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(Some(&Registerer::new(registry).wrap_with_prefix("cortex_")), "usage-tracker-instance-ring").as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating usage-tracker instance ring KV client")?;
    let ring = new_instance_ring_client(&ut_cfg.instance_ring, Arc::clone(&kv))
        .map_err(|e| anyhow!("{e}"))?;
    let svc = ring.clone().into_service();
    Ok((ring, svc, kv))
}

pub(crate) fn init_partition_ring(
    _cfg: &mimir_config::MimirConfig,
    ut_cfg: &Config,
    instance_ring: Arc<mimir_ring::ring::Ring>,
    memberlist: Option<Arc<MemberlistKv>>,
    registry: &Registry,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
) -> Result<
    (
        Arc<MultiPartitionInstanceRing>,
        Arc<PartitionRingWatcher>,
        Arc<ManagedBasicService>,
        Arc<dyn KvClient>,
        Arc<PartitionRingEditor>,
    ),
> {
    let watcher_kv = build_kv_client_with_multi_config_provider(
        &ut_cfg.partition_ring.kvstore,
        partition_ring_desc_codec(),
        memberlist.clone(),
        registerer_with_kv_name(Some(&Registerer::new(registry).wrap_with_prefix("cortex_")), "usage-tracker-partitions-watcher").as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating usage-tracker partition ring KV client")?;
    let watcher = new_partition_ring_watcher(
        Arc::clone(&watcher_kv),
        PartitionRingOptions::default(),
    );
    let watcher_service = watcher.clone().into_service();
    let multi = MultiPartitionInstanceRing::new(
        watcher.clone(),
        instance_ring,
        ut_cfg.instance_ring.heartbeat_timeout,
    );
    let editor = Arc::new(PartitionRingEditor::new(
        UT_PARTITION_RING_KEY,
        Arc::clone(&watcher_kv),
    ));
    Ok((Arc::new(multi), watcher, watcher_service, watcher_kv, editor))
}

pub(crate) fn init_tracker(
    ut_cfg: &Config,
    instance_ring: Arc<mimir_ring::ring::Ring>,
    partition_ring: Arc<MultiPartitionInstanceRing>,
    partition_kv: Arc<dyn KvClient>,
    instance_kv: Arc<dyn KvClient>,
    partition_watcher: Arc<PartitionRingWatcher>,
    registry: &Registry,
) -> Result<Arc<UsageTracker>> {
    let snapshots_bucket = Arc::new(
        BucketClient::new_client(
            &ut_cfg.snapshots_storage,
            "usage-tracker-snapshots",
            Some(registry),
        )
        .context("unable to create usage-tracker snapshots storage client")?,
    );
    let events_writer = KafkaWriterClient::new(
        &ut_cfg.events_storage_writer,
        20,
        Some(registry),
        KafkaWriterClientOptions::default(),
    )
    .context("failed to create Kafka writer client for usage-tracker")?;
    let snapshots_writer = KafkaWriterClient::new(
        &ut_cfg.snapshots_metadata_writer,
        20,
        Some(registry),
        KafkaWriterClientOptions::default(),
    )
    .context("failed to create Kafka writer client for usage-tracker snapshots metadata")?;
    let events_reader = KafkaReaderClient::new(&ut_cfg.events_storage_reader, None)
        .context("failed to create Kafka reader client for usage-tracker")?;
    let snapshots_reader = KafkaReaderClient::new(&ut_cfg.snapshots_metadata_reader, None)
        .context("failed to create Kafka reader client for usage-tracker snapshots metadata")?;
    let events_topic = ut_cfg.events_storage_writer.topic.clone();
    let snapshots_topic = ut_cfg.snapshots_metadata_writer.topic.clone();
    let compression = mimir_storage::ingest::kafka_producer_compression_from_config(
        &ut_cfg.events_storage_writer.producer_compression,
    )
    .unwrap_or(KafkaCompression::Snappy);
    let broker_factory = {
        let events_writer = Arc::clone(&events_writer);
        let snapshots_writer = Arc::clone(&snapshots_writer);
        let events_reader = Arc::new(events_reader);
        let snapshots_reader = Arc::new(snapshots_reader);
        Arc::new(move |_partition: i32| {
            Arc::new(KafkaPartitionBroker::new(
                Arc::clone(&events_writer),
                Arc::clone(&snapshots_writer),
                Arc::clone(&events_reader),
                Arc::clone(&snapshots_reader),
                events_topic.clone(),
                snapshots_topic.clone(),
                compression,
                Duration::from_secs(1),
            )) as Arc<dyn PartitionBroker>
        })
    };
    UsageTracker::new(
        ut_cfg.clone(),
        instance_ring,
        partition_ring,
        partition_kv,
        instance_kv,
        partition_watcher,
        snapshots_bucket,
        broker_factory,
        Some(Arc::new(registry.clone())),
    )
    .map_err(|e| anyhow!("{e}"))
}

pub(crate) async fn start(
    module: &UsageTrackerModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    // UsageTrackerInstanceRing -> MemberlistKV.
    add_module(modules, "usage-tracker-instance-ring", &module.instance_ring_service);
    start_service(
        logger,
        "usage-tracker-instance-ring",
        &(module.instance_ring_service.clone() as Arc<dyn Service>),
    )
    .await?;
    // UsageTrackerPartitionRing -> UsageTrackerInstanceRing.
    add_module(modules, "usage-tracker-partition-ring", &module.partition_ring_service);
    start_service(
        logger,
        "usage-tracker-partition-ring",
        &(module.partition_ring_service.clone() as Arc<dyn Service>),
    )
    .await?;
    // UsageTracker -> both rings.
    if let Some(service) = &module.service {
        modules.add("usage-tracker", {
            let svc = Arc::clone(service);
            Arc::new(move || svc.state())
        });
        start_service(logger, "usage-tracker", service).await?;
        module_failure_listener(service, "usage-tracker".to_string(), module_failed_tx);
    }
    Ok(())
}

pub(crate) fn index_links(module: &UsageTrackerModule) -> Vec<crate::http::IndexPageLink> {
    let mut links = Vec::new();
    if module.tracker.is_some() {
        links.push(crate::http::IndexPageLink {
            desc: "Partitions".to_string(),
            path: "usage-tracker/partitions".to_string(),
            dangerous: false,
        });
    }
    links.extend([
        crate::http::IndexPageLink {
            desc: "Instance ring status".to_string(),
            path: "usage-tracker/instance-ring".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "Partition ring status".to_string(),
            path: "usage-tracker/partition-ring".to_string(),
            dangerous: false,
        },
    ]);
    links
}

pub(crate) fn router(
    module: &UsageTrackerModule,
    editor: Arc<PartitionRingEditor>,
) -> Router {
    let instance_ring = Arc::clone(&module.instance_ring);
    let heartbeat_timeout = module.heartbeat_timeout;
    let partition_reader = Arc::clone(&module.partition_ring_watcher)
        as Arc<dyn mimir_ring::partition_ring::PartitionRingReader>;
    let partition_editor = editor;

    let ring_router = ring_router(instance_ring, heartbeat_timeout, partition_reader, partition_editor);
    let Some(tracker) = module.tracker.clone() else {
        return ring_router;
    };
    let downscale = Arc::clone(&tracker);
    let prepare = |tracker: Arc<mimir_usagetracker::UsageTracker>| {
        move |req: Request| {
            let tracker = Arc::clone(&tracker);
            async move {
                let method = req.method().to_string();
                match tracker.prepare_instance_ring_downscale(&method).await {
                    Ok(v) => axum::Json(v).into_response(),
                    Err(e) => (StatusCode::SERVICE_UNAVAILABLE, format!("{e}\n")).into_response(),
                }
            }
        }
    };

    let partitions = {
        let tracker = Arc::clone(&tracker);
        move |headers: HeaderMap| {
            let tracker = Arc::clone(&tracker);
            async move {
                let accepts_json = headers
                    .get(axum::http::header::ACCEPT)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.contains("application/json"));
                if !accepts_json {
                    return tracker.partitions_handler().await;
                }
                if tracker.state() != mimir_common::services::State::Running {
                    return mimir_usagetracker::debug_http::html_response(
                        "Usage-tracker is not running yet.".to_string(),
                    );
                }
                let mut owned: Vec<i32> = tracker.partitions.read().keys().copied().collect();
                owned.sort_unstable();
                let now = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
                    .with_timezone(&chrono::Local)
                    .fixed_offset();
                let body = GoJson::Object(vec![
                    ("now".to_string(), GoJson::time(&now)),
                    (
                        "instance_id".to_string(),
                        GoJson::str(&tracker.cfg.instance_ring.instance_id),
                    ),
                    (
                        "partitions".to_string(),
                        GoJson::Array(
                            owned
                                .iter()
                                .map(|&p| GoJson::int(i128::from(p)))
                                .collect(),
                        ),
                    ),
                ])
                .encode();
                (
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    body,
                )
                    .into_response()
            }
        }
    };
    let partition = {
        let tracker = Arc::clone(&tracker);
        move |AxumPath(partition): AxumPath<String>, req: Request| {
            let tracker = Arc::clone(&tracker);
            async move {
                let tenant = mimir_common::tenant::extract_org_id_from_http_headers(req.headers())
                    .unwrap_or_default();
                match partition.parse::<i32>() {
                    Ok(p) => tracker.partition_handler(p, &tenant).await,
                    Err(_) => (
                        StatusCode::BAD_REQUEST,
                        format!("invalid partition ID: {partition}\n"),
                    )
                        .into_response(),
                }
            }
        }
    };
    Router::new()
        .route(
            "/usage-tracker/prepare-instance-ring-downscale",
            get(prepare(Arc::clone(&downscale)))
                .post(prepare(Arc::clone(&downscale)))
                .delete(prepare(downscale)),
        )
        .route("/usage-tracker/partitions", get(partitions))
        .route("/usage-tracker/partitions/:partition", get(partition))
        .merge(ring_router)
}

fn ring_router(
    instance_ring: Arc<mimir_ring::ring::Ring>,
    heartbeat_timeout: Duration,
    partition_reader: Arc<dyn mimir_ring::partition_ring::PartitionRingReader>,
    partition_editor: Arc<PartitionRingEditor>,
) -> Router {
    let instance_ring_get = {
        let ring = Arc::clone(&instance_ring);
        move |req: Request| {
            let ring = Arc::clone(&ring);
            async move {
                let handler = RingPageHandler::new(ring, heartbeat_timeout, StatusPageConfig::default());
                let headers = req.headers().clone();
                let query = req.uri().query().map(str::to_string);
                handler.handle_get(&headers, query.as_deref()).await
            }
        }
    };
    let instance_ring_post = {
        let ring = Arc::clone(&instance_ring);
        move |req: Request| {
            let ring = Arc::clone(&ring);
            async move {
                let handler = RingPageHandler::new(ring, heartbeat_timeout, StatusPageConfig::default());
                handler.handle_post(req).await
            }
        }
    };
    let partition_get = {
        let reader = Arc::clone(&partition_reader);
        let editor = Arc::clone(&partition_editor);
        move |headers: HeaderMap, RawQuery(q): RawQuery| {
            let reader = Arc::clone(&reader);
            let editor = Arc::clone(&editor);
            async move {
                mimir_ring::partition_ring::http::handle_partition_ring_get(
                    AxumState(mimir_ring::partition_ring::http::PartitionRingPageState {
                        reader,
                        editor,
                    }),
                    headers,
                    RawQuery(q),
                )
                .await
            }
        }
    };
    let partition_post = {
        let reader = Arc::clone(&partition_reader);
        let editor = Arc::clone(&partition_editor);
        move |req: Request| {
            let reader = Arc::clone(&reader);
            let editor = Arc::clone(&editor);
            async move {
                mimir_ring::partition_ring::http::handle_partition_ring_post(
                    AxumState(mimir_ring::partition_ring::http::PartitionRingPageState {
                        reader,
                        editor,
                    }),
                    req,
                )
                .await
            }
        }
    };

    Router::new()
        .route(
            "/usage-tracker/instance-ring",
            get(instance_ring_get).post(instance_ring_post),
        )
        .route(
            "/usage-tracker/partition-ring",
            get(partition_get).post(partition_post),
        )
}

pub(crate) struct UsageTrackerGrpc {
    tracker: Arc<UsageTracker>,
}

pub(crate) fn grpc_service(module: &UsageTrackerModule) -> Option<UsageTrackerGrpc> {
    module.tracker.as_ref().map(|tracker| UsageTrackerGrpc {
        tracker: Arc::clone(tracker),
    })
}

#[async_trait::async_trait]
impl mimir_usagetracker::usagetrackerpb::usage_tracker_server::UsageTracker
    for UsageTrackerGrpc
{
    async fn track_series_batch(
        &self,
        request: tonic::Request<TrackSeriesBatchRequest>,
    ) -> Result<tonic::Response<mimir_usagetracker::usagetrackerpb::TrackSeriesBatchResponse>, tonic::Status>
    {
        self.tracker
            .track_series_batch(request.into_inner())
            .await
            .map(tonic::Response::new)
            .map_err(|e| tonic::Status::unknown(e.to_string()))
    }

    async fn get_users_close_to_limit(
        &self,
        request: tonic::Request<GetUsersCloseToLimitRequest>,
    ) -> Result<
        tonic::Response<mimir_usagetracker::usagetrackerpb::GetUsersCloseToLimitResponse>,
        tonic::Status,
    > {
        self.tracker
            .get_users_close_to_limit(request.into_inner())
            .map(tonic::Response::new)
            .map_err(|e| tonic::Status::unknown(e.to_string()))
    }
}

#[allow(dead_code)]
pub(crate) fn check_ready(module: &UsageTrackerModule) -> Result<(), String> {
    module
        .tracker
        .as_ref()
        .map_or(Ok(()), |tracker| tracker.check_ready())
}
#[cfg(test)]
mod tests {
    use super::*;

    // cmdapp P1-7: usage-tracker instance and partition rings default to the collectors/ prefix
    // (RegisterFlagsWithPrefix("usage-tracker.{instance,partition}-ring.", "collectors/")) and
    // decode the full kvstore block.
    #[test]
    fn ring_kvstores_default_to_collectors_prefix() {
        let mut cfg = mimir_config::MimirConfig::default();
        let c = build_config(&cfg);
        assert_eq!(c.instance_ring.kvstore.store, "memberlist");
        assert_eq!(c.instance_ring.kvstore.prefix, "collectors/");
        assert_eq!(c.partition_ring.kvstore.store, "memberlist");
        assert_eq!(c.partition_ring.kvstore.prefix, "collectors/");

        cfg.extra_sections.insert(
            "usage_tracker".to_string(),
            serde_yaml::from_str(
                "instance_ring:\n  kvstore:\n    store: consul\n    consul:\n      host: consul:8500\n",
            )
            .unwrap(),
        );
        let c = build_config(&cfg);
        assert_eq!(c.instance_ring.kvstore.store, "consul");
        assert_eq!(c.instance_ring.kvstore.prefix, "collectors/");
        assert_eq!(c.instance_ring.kvstore.consul.host, "consul:8500");
    }
}
