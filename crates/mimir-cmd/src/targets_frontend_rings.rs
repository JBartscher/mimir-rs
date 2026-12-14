//! Query-frontend ring dependencies: pkg/mimir/modules.go initIngesterRing,
//! initQuerierRing and pkg/querier/querier_ring.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use axum::extract::{RawQuery, Request};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::Router;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::{
    basic_service, BoxFuture, ManagedBasicService, Service, ServiceError, State,
};
use mimir_config::{GoDuration, MimirConfig};
use mimir_proto::ringpb::InstanceState;
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::kv::multi::runtime_config_provider;
use mimir_ring::kv::{
    build_kv_client_with_multi_config_provider, registerer_with_kv_name, Registerer,
};
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_strategy::{DefaultReplicationStrategy, Operation};
use mimir_ring::ring::{to_status_page_config, Ring, RingSettings};
use prometheus::core::Collector;
use prometheus::proto::{Gauge as ProtoGauge, Metric, MetricFamily, MetricType};
use prometheus::{Gauge, Opts, Registry};

use crate::targets::{extra_bool, extra_duration, extra_i64, extra_str};

pub(crate) const INGESTER_RING_MODULE: &str = "ingester-ring";
pub(crate) const QUERIER_RING_MODULE: &str = "querier-ring";
const QUERIER_RING_KEY: &str = "querier";

/// Mimir 3.2.5: planning.QueryPlanV21.
pub(crate) const MAX_SUPPORTED_QUERY_PLAN_VERSION: u64 = 21;
/// Key in InstanceDesc.Versions: querier.MaximumSupportedQueryPlanVersion.
const QUERY_PLAN_VERSION_KEY: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum QueryPlanVersionError {
    Ring(String),
    NoHealthyQueriers,
    MissingVersion,
}

impl std::fmt::Display for QueryPlanVersionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ring(err) => write!(
                f,
                "could not compute maximum supported query plan version: could not get all queriers from the ring: {err}"
            ),
            Self::NoHealthyQueriers => f.write_str(
                "could not compute maximum supported query plan version: no healthy queriers in the ring",
            ),
            Self::MissingVersion => f.write_str(
                "could not compute maximum supported query plan version: at least one querier in the ring is not reporting a supported query plan version",
            ),
        }
    }
}

impl std::error::Error for QueryPlanVersionError {}

#[derive(Clone)]
pub(crate) struct QueryFrontendRings {
    pub ingester_ring: Arc<Ring>,
    pub ingester_ring_status: StatusPageConfig,
    pub querier_ring: Arc<Ring>,
    pub querier_ring_status: StatusPageConfig,
    pub services: Vec<(String, Arc<dyn Service>)>,
}

fn cortex_registerer(registry: &Registry) -> Registerer {
    Registerer::new(registry).wrap_with_prefix("cortex_")
}

fn build_ingester_ring(
    cfg: &MimirConfig,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
) -> Result<(Arc<Ring>, StatusPageConfig)> {
    let cortex = cortex_registerer(registry);
    let kv = build_kv_client_with_multi_config_provider(
        &cfg.ingester.ring.kvstore,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(Some(&cortex), "ingester-ring").as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .map_err(|err| anyhow!("creating ingester ring KV client: {err}"))?;
    let ring = Ring::with_store_and_strategy(
        RingSettings::try_from_config(&cfg.ingester.ring)
            .map_err(|err| anyhow!("creating ingester ring: {err}"))?,
        "ingester",
        "ring",
        kv,
        Arc::new(DefaultReplicationStrategy),
        Some(&cortex),
    )
    .map_err(|err| anyhow!("creating ingester ring: {err}"))?;
    let mut status = to_status_page_config(&cfg.ingester.ring);
    // pkg/mimir/modules.go initIngesterRing.
    status.hide_tokens_ui_elements = cfg.ingest_storage.enabled;
    Ok((ring, status))
}

fn duration_field(cfg: &MimirConfig, path: &[&str], flag: &str, default: Duration) -> GoDuration {
    GoDuration::from_nanos(
        extra_duration(cfg, path, flag, default)
            .as_nanos()
            .min(i64::MAX as u128) as i64,
    )
}

/// pkg/util/ring_config.go CommonRingConfig for querier.ring.
pub(crate) fn querier_ring_config(
    cfg: &MimirConfig,
) -> Result<mimir_config::ingester::RingConfig> {
    Ok(mimir_config::ingester::RingConfig {
        kvstore: crate::targets_storegateway::kv_store_config_csv(cfg, "querier", &["ring"])?,
        instance_interface_names: crate::targets_storegateway::effective_string_list(
            cfg,
            &["querier", "ring", "instance_interface_names"],
        )
        .map_err(|e| anyhow!("querier init: {e}"))?,
        heartbeat_period: duration_field(
            cfg,
            &["querier", "ring", "heartbeat_period"],
            "querier.ring.heartbeat-period",
            Duration::from_secs(15),
        ),
        heartbeat_timeout: duration_field(
            cfg,
            &["querier", "ring", "heartbeat_timeout"],
            "querier.ring.heartbeat-timeout",
            Duration::from_secs(60),
        ),
        instance_id: extra_str(
            cfg,
            &["querier", "ring", "instance_id"],
            "querier.ring.instance-id",
            &mimir_config::ingester::default_hostname(),
        ),
        instance_port: extra_i64(
            cfg,
            &["querier", "ring", "instance_port"],
            "querier.ring.instance-port",
            0,
        ),
        instance_addr: extra_str(
            cfg,
            &["querier", "ring", "instance_addr"],
            "querier.ring.instance-addr",
            "",
        ),
        instance_enable_ipv6: extra_bool(
            cfg,
            &["querier", "ring", "instance_enable_ipv6"],
            "querier.ring.instance-enable-ipv6",
            false,
        ),
        ..Default::default()
    })
}

fn build_querier_ring(
    cfg: &MimirConfig,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
) -> Result<Arc<Ring>> {
    let rc = querier_ring_config(cfg)?;
    let cortex = cortex_registerer(registry);
    let kv = build_kv_client_with_multi_config_provider(
        &rc.kvstore,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(Some(&cortex), "querier-ring").as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .map_err(|err| anyhow!("creating querier ring KV client: {err}"))?;
    let settings = RingSettings {
        heartbeat_timeout: rc
            .heartbeat_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(60)),
        replication_factor: 1,
        zone_awareness_enabled: false,
        excluded_zones: Vec::new(),
        subring_cache_disabled: false,
    };
    Ring::with_store_and_strategy(
        settings,
        "querier",
        QUERIER_RING_KEY,
        kv,
        Arc::new(DefaultReplicationStrategy),
        Some(&cortex),
    )
    .map_err(|err| anyhow!("creating querier ring: {err}"))
}

fn querier_ring_status() -> StatusPageConfig {
    StatusPageConfig {
        hide_tokens_ui_elements: true,
        show_versions: true,
        component_names: HashMap::from([(
            QUERY_PLAN_VERSION_KEY,
            "maximum supported query plan version".to_string(),
        )]),
        instance_link: None,
    }
}

/// RingQueryPlanVersionProvider.GetMaximumSupportedQueryPlanVersion.
pub(crate) fn maximum_supported_query_plan_version(
    ring: &Arc<Ring>,
) -> std::result::Result<u64, QueryPlanVersionError> {
    let op = Operation::new(
        &[
            InstanceState::Active,
            InstanceState::Pending,
            InstanceState::Joining,
            InstanceState::Leaving,
        ],
        &[],
    );
    let instances = ring
        .get_all_healthy(op)
        .map_err(|err| QueryPlanVersionError::Ring(err.to_string()))?
        .instances;
    if instances.is_empty() {
        return Err(QueryPlanVersionError::NoHealthyQueriers);
    }
    let mut lowest = u64::MAX;
    for instance in &instances {
        let Some(version) = instance.versions.get(&QUERY_PLAN_VERSION_KEY) else {
            return Err(QueryPlanVersionError::MissingVersion);
        };
        lowest = lowest.min(*version);
    }
    Ok(lowest)
}

struct QuerierRingVersionCollector {
    ring: Arc<Ring>,
    desc: prometheus::core::Desc,
}

impl QuerierRingVersionCollector {
    fn new(ring: Arc<Ring>) -> Self {
        let desc = match prometheus::core::Desc::new(
            "cortex_query_frontend_querier_ring_calculated_maximum_supported_query_plan_version"
                .to_string(),
            "The maximum supported query plan version calculated from the querier ring."
                .to_string(),
            Vec::new(),
            HashMap::new(),
        ) {
            Ok(desc) => desc,
            Err(err) => panic!("invalid query-frontend querier ring metric descriptor: {err}"),
        };
        Self { ring, desc }
    }
}

impl Collector for QuerierRingVersionCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut family = MetricFamily::default();
        family.set_name(
            "cortex_query_frontend_querier_ring_calculated_maximum_supported_query_plan_version"
                .to_string(),
        );
        family.set_help(
            "The maximum supported query plan version calculated from the querier ring."
                .to_string(),
        );
        family.set_field_type(MetricType::GAUGE);
        let mut metric = Metric::default();
        let mut gauge = ProtoGauge::default();
        gauge.set_value(
            maximum_supported_query_plan_version(&self.ring)
                .map(|version| version as f64)
                .unwrap_or(-1.0),
        );
        metric.set_gauge(gauge);
        family.set_metric(vec![metric].into());
        vec![family]
    }
}

/// Go `querier.RingQueryPlanVersionProvider`.
pub(crate) struct RingQueryPlanVersionProvider {
    ring: Arc<Ring>,
}

impl RingQueryPlanVersionProvider {
    /// Go `NewRingQueryPlanVersionProvider`, which registers the plan version gauges.
    pub(crate) fn new(ring: Arc<Ring>, registry: &Registry) -> Self {
        register_version_metrics(&ring, registry);
        Self { ring }
    }
}

impl mimir_streamingpromql::planning::QueryPlanVersionProvider for RingQueryPlanVersionProvider {
    fn get_maximum_supported_query_plan_version(
        &self,
        _ctx: Option<&mimir_streamingpromql::planning::QueryContext>,
    ) -> std::result::Result<mimir_streamingpromql::planning::QueryPlanVersion, String> {
        maximum_supported_query_plan_version(&self.ring)
            .map(mimir_streamingpromql::planning::QueryPlanVersion)
            .map_err(|err| err.to_string())
    }
}

fn register_version_metrics(ring: &Arc<Ring>, registry: &Registry) {
    let _ = registry.register(Box::new(QuerierRingVersionCollector::new(Arc::clone(ring))));
    let expected = Gauge::with_opts(Opts::new(
        "cortex_query_frontend_querier_ring_expected_maximum_supported_query_plan_version",
        "The maximum supported query plan version this process was compiled to support.",
    ));
    if let Ok(gauge) = expected {
        gauge.set(MAX_SUPPORTED_QUERY_PLAN_VERSION as f64);
        let _ = registry.register(Box::new(gauge));
    }
}

fn ring_service(ring: Arc<Ring>) -> Arc<ManagedBasicService> {
    ring.into_service()
}

/// querier.NewRingService: run the ring client, but only report Running once the ring
/// has a querier with a supported query plan version (or 30s elapse).
fn querier_ring_service(
    ring: Arc<Ring>,
    wait_for_queriers: bool,
    logger: Arc<dyn Logger>,
) -> Arc<dyn Service> {
    let ring_service = ring_service(Arc::clone(&ring));
    if !wait_for_queriers {
        return ring_service;
    }

    let starting_ring = Arc::clone(&ring_service);
    let starting_version_ring = Arc::clone(&ring);
    let starting_logger = Arc::clone(&logger);
    let running_ring = Arc::clone(&ring_service);
    let stopping_ring = Arc::clone(&ring_service);
    basic_service(
        Some(Box::new(move |ctx| {
            let ring = Arc::clone(&starting_ring);
            let version_ring = Arc::clone(&starting_version_ring);
            let logger = Arc::clone(&starting_logger);
            Box::pin(async move {
                ring.start_async(ctx.child()).await.map_err(|err| {
                    ServiceError::failure(format!("failed to start querier ring client: {err}"))
                })?;
                ring.await_running().await.map_err(|err| {
                    ServiceError::failure(format!("failed to start querier ring client: {err}"))
                })?;
                let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                loop {
                    if maximum_supported_query_plan_version(&version_ring).is_ok() {
                        logger.log(LogLevel::Info, &[("msg", "querier ring is populated")]);
                        return Ok(());
                    }
                    if tokio::time::Instant::now() >= deadline {
                        logger.log(
                            LogLevel::Warn,
                            &[(
                                "msg",
                                "timed out waiting for the querier ring to be populated, queries may fail until it is",
                            )],
                        );
                        return Ok(());
                    }
                    tokio::select! {
                        _ = ctx.canceled() => return Ok(()),
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                    }
                }
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |ctx| {
            let ring = Arc::clone(&running_ring);
            Box::pin(async move {
                loop {
                    if matches!(ring.state(), State::Failed | State::Terminated) {
                        return Err(ServiceError::failure("querier ring client failed"));
                    }
                    tokio::select! {
                        _ = ctx.canceled() => return Ok(()),
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                    }
                }
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |_failure| {
            let ring = Arc::clone(&stopping_ring);
            Box::pin(async move {
                ring.stop_async();
                let _ = ring.await_terminated().await;
                Ok(())
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
    )
}

pub(crate) fn build_rings(
    cfg: &MimirConfig,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
    logger: Arc<dyn Logger>,
    wait_for_querier_ring: bool,
    ingester_ring: Option<Arc<Ring>>,
) -> Result<QueryFrontendRings> {
    let external_ingester_ring = ingester_ring.is_some();
    let (ingester_ring, ingester_ring_status) = match ingester_ring {
        Some(ring) => {
            let mut status = to_status_page_config(&cfg.ingester.ring);
            status.hide_tokens_ui_elements = cfg.ingest_storage.enabled;
            (ring, status)
        }
        None => build_ingester_ring(cfg, memberlist.clone(), runtime_config.clone(), registry)?,
    };
    let querier_ring = build_querier_ring(cfg, memberlist, runtime_config, registry)?;
    let querier_service =
        querier_ring_service(Arc::clone(&querier_ring), wait_for_querier_ring, logger);
    let mut services = vec![(QUERIER_RING_MODULE.to_string(), querier_service)];
    if !external_ingester_ring {
        let ingester_service: Arc<dyn Service> = ring_service(Arc::clone(&ingester_ring));
        services.push((INGESTER_RING_MODULE.to_string(), ingester_service));
    }
    Ok(QueryFrontendRings {
        ingester_ring,
        ingester_ring_status,
        querier_ring,
        querier_ring_status: querier_ring_status(),
        services,
    })
}

pub(crate) fn router(
    rings: &QueryFrontendRings,
    ingester_http_serves_ring: bool,
) -> Router {
    let mut router = Router::new();
    let mut routes = Vec::new();
    // When the ingester module runs in this process it registers /ingester/ring on the
    // application router. Otherwise the query-frontend owns the ring and must serve it.
    if !ingester_http_serves_ring {
        routes.push((
            "/ingester/ring",
            Arc::clone(&rings.ingester_ring),
            rings.ingester_ring_status.clone(),
        ));
    }
    routes.push((
        "/querier/ring",
        Arc::clone(&rings.querier_ring),
        rings.querier_ring_status.clone(),
    ));
    for (path, ring, status) in routes {
        let get_handler = {
            let ring = Arc::clone(&ring);
            let status = status.clone();
            move |headers: HeaderMap, RawQuery(query): RawQuery| {
                let ring = Arc::clone(&ring);
                let status = status.clone();
                async move {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> = ring;
                    RingPageHandler::new(access, Duration::from_secs(60), status)
                        .handle_get(&headers, query.as_deref())
                        .await
                }
            }
        };
        let post_handler = {
            let ring = Arc::clone(&ring);
            let status = status.clone();
            move |request: Request| {
                let ring = Arc::clone(&ring);
                let status = status.clone();
                async move {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> = ring;
                    RingPageHandler::new(access, Duration::from_secs(60), status)
                        .handle_post(request)
                        .await
                }
            }
        };
        router = router.route(path, get(get_handler).post(post_handler));
    }
    router
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn querier_ring_config_forwards_consul_etcd_and_multi_subconfigs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mimir.yaml");
        std::fs::write(
            &path,
            "querier:
  ring:
    kvstore:
      store: multi
      prefix: custom/
      consul:
        host: consul.svc:8500
        acl_token: secret-tok
        consistent_reads: true
      etcd:
        endpoints: [etcd-0:2379, etcd-1:2379]
        tls_enabled: true
      multi:
        primary: consul
        secondary: etcd
        mirror_enabled: true
",
        )
        .unwrap();
        let outcome = crate::cli::parse_cli_for_run(
            "mimir",
            &[
                format!("-config.file={}", path.display()),
                "-target=query-frontend".to_string(),
            ],
        );
        let cfg = outcome.config.expect("parse config");
        let rc = querier_ring_config(&cfg).unwrap();
        assert_eq!(rc.kvstore.store, "multi");
        assert_eq!(rc.kvstore.prefix, "custom/");
        assert_eq!(rc.kvstore.consul.host, "consul.svc:8500");
        assert_eq!(rc.kvstore.consul.acl_token, "secret-tok");
        assert!(rc.kvstore.consul.consistent_reads);
        assert_eq!(
            rc.kvstore.etcd.endpoints,
            vec!["etcd-0:2379".to_string(), "etcd-1:2379".to_string()]
        );
        assert!(rc.kvstore.etcd.tls_enabled);
        assert_eq!(rc.kvstore.multi.primary, "consul");
        assert_eq!(rc.kvstore.multi.secondary, "etcd");
        assert!(rc.kvstore.multi.mirror_enabled);
    }
}
