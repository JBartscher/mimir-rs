//! Querier ring plan-version provider and ring service.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/querier_ring.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::{
    basic_service, start_and_await_running, stop_and_await_terminated, BoxFuture, Listener,
    ListenerHandle, ManagedBasicService, Service, ServiceContext, ServiceError, State,
};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_ring::ring::replication_strategy::{Operation, REPORTING};
use mimir_ring::ring::{Ring, RingError};
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Gauge as ProtoGauge, Metric, MetricFamily, MetricType};
use prometheus::{Gauge, GaugeVec, Opts, Registry};
use tokio::sync::mpsc;

pub const QUERY_PLAN_VERSION_LABEL: &str = "__query_plan_version__";
pub const DEFAULT_QUERY_PLAN_VERSION: u64 = 0;
/// Key in InstanceDesc.Versions used by queriers to advertise their plan version.
pub const MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION: u64 = 1;
/// planning.MaximumSupportedQueryPlanVersion.
pub const MAX_SUPPORTED_QUERY_PLAN_VERSION: u64 = 21;
pub const RING_NUM_TOKENS: usize = 1;
pub const QUERIER_RING_KEY: &str = "querier";

pub const CALCULATED_MAX_SUPPORTED_VERSION_METRIC: &str =
    "cortex_query_frontend_querier_ring_calculated_maximum_supported_query_plan_version";
pub const EXPECTED_MAX_SUPPORTED_VERSION_METRIC: &str =
    "cortex_query_frontend_querier_ring_expected_maximum_supported_query_plan_version";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueryPlanVersionError {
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

pub trait QueryPlanVersionProvider: Send + Sync {
    fn version(&self) -> u64;
    fn max_supported_version(&self) -> u64 {
        self.version()
    }
}

#[derive(Clone, Debug)]
pub struct StaticQueryPlanVersionProvider {
    pub version: u64,
}

impl QueryPlanVersionProvider for StaticQueryPlanVersionProvider {
    fn version(&self) -> u64 {
        self.version
    }
}

pub fn maximum_supported_version_query_plan_version_provider() -> StaticQueryPlanVersionProvider {
    StaticQueryPlanVersionProvider {
        version: MAX_SUPPORTED_QUERY_PLAN_VERSION,
    }
}

pub fn query_plan_versioning_op() -> Operation {
    Operation::new(
        &[
            InstanceState::Active,
            InstanceState::Pending,
            InstanceState::Joining,
            InstanceState::Leaving,
        ],
        &[],
    )
}

#[derive(Clone)]
pub struct QueryPlanVersionGauge {
    desc: Desc,
    ring: Arc<Ring>,
}

impl QueryPlanVersionGauge {
    pub fn new(ring: Arc<Ring>) -> Result<Self, String> {
        let desc = Desc::new(
            CALCULATED_MAX_SUPPORTED_VERSION_METRIC.to_string(),
            "The maximum supported query plan version calculated from the querier ring."
                .to_string(),
            Vec::new(),
            HashMap::new(),
        )
        .map_err(|err| err.to_string())?;
        Ok(Self { desc, ring })
    }
}

impl Collector for QueryPlanVersionGauge {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let value = maximum_supported_query_plan_version(&self.ring)
            .map(|version| version as f64)
            .unwrap_or(-1.0);
        let mut gauge = ProtoGauge::default();
        gauge.set_value(value);
        let mut metric = Metric::default();
        metric.set_gauge(gauge);
        let mut family = MetricFamily::default();
        family.set_name(CALCULATED_MAX_SUPPORTED_VERSION_METRIC.to_string());
        family.set_help(
            "The maximum supported query plan version calculated from the querier ring."
                .to_string(),
        );
        family.set_field_type(MetricType::GAUGE);
        family.set_metric(vec![metric].into());
        vec![family]
    }
}

pub struct RingQueryPlanVersionProvider {
    ring: Arc<Ring>,
}

impl RingQueryPlanVersionProvider {
    pub fn new(ring: Arc<Ring>, registry: Option<&Registry>) -> Self {
        if let Some(registry) = registry {
            if let Ok(gauge) = QueryPlanVersionGauge::new(Arc::clone(&ring)) {
                let _ = registry.register(Box::new(gauge));
            }
            if let Ok(expected) = Gauge::with_opts(Opts::new(
                EXPECTED_MAX_SUPPORTED_VERSION_METRIC,
                "The maximum supported query plan version this process was compiled to support.",
            )) {
                expected.set(MAX_SUPPORTED_QUERY_PLAN_VERSION as f64);
                let _ = registry.register(Box::new(expected));
            }
        }
        Self { ring }
    }

    fn instance_version(instance: &InstanceDesc) -> Option<u64> {
        instance
            .versions
            .get(&MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION)
            .copied()
    }

    pub fn version_for(&self, _tenant_id: &str) -> Result<u64, QueryPlanVersionError> {
        maximum_supported_query_plan_version(&self.ring)
    }
}

impl QueryPlanVersionProvider for RingQueryPlanVersionProvider {
    fn version(&self) -> u64 {
        self.version_for("").unwrap_or(DEFAULT_QUERY_PLAN_VERSION)
    }
}

pub fn maximum_supported_query_plan_version(ring: &Ring) -> Result<u64, QueryPlanVersionError> {
    let instances = ring
        .get_all_healthy(query_plan_versioning_op())
        .map_err(|err| QueryPlanVersionError::Ring(err.to_string()))?
        .instances;
    if instances.is_empty() {
        return Err(QueryPlanVersionError::NoHealthyQueriers);
    }
    let mut lowest = u64::MAX;
    for instance in &instances {
        let Some(version) = RingQueryPlanVersionProvider::instance_version(instance) else {
            return Err(QueryPlanVersionError::MissingVersion);
        };
        lowest = lowest.min(version);
    }
    Ok(lowest)
}

#[derive(Clone)]
pub struct QuerierRing {
    pub ring: Arc<Ring>,
}

impl QuerierRing {
    pub fn new(ring: Arc<Ring>) -> Self {
        Self { ring }
    }

    pub fn instances(&self) -> Result<Vec<InstanceDesc>, RingError> {
        Ok(self.ring.get_all_healthy(REPORTING)?.instances)
    }

    pub async fn wait_for_queriers_in_ring(&self, count: usize) -> Result<(), RingError> {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            match self.instances() {
                Ok(instances) if instances.len() >= count => return Ok(()),
                Ok(_) => {}
                Err(RingError::EmptyRing) => {}
                Err(err) => return Err(err),
            }
            if std::time::Instant::now() >= deadline {
                return Err(RingError::EmptyRing);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

pub struct RingService {
    inner: Arc<ManagedBasicService>,
    pub ring: Arc<Ring>,
    pub ring_client: Arc<ManagedBasicService>,
    pub metrics: RingMetrics,
}

pub struct RingMetrics {
    pub instances: Gauge,
    pub versions: GaugeVec,
}

impl RingMetrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        let instances = Gauge::with_opts(Opts::new(
            "cortex_querier_ring_instances",
            "Number of querier instances in the ring.",
        ))
        .unwrap_or_else(|_| panic!("invalid metric cortex_querier_ring_instances"));
        let versions = match GaugeVec::new(
            Opts::new(
                "cortex_querier_ring_plan_versions",
                "Number of queriers per query plan version.",
            ),
            &["version"],
        ) {
            Ok(versions) => versions,
            Err(_) => panic!("invalid metric cortex_querier_ring_plan_versions"),
        };
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(instances.clone()));
            let _ = registry.register(Box::new(versions.clone()));
        }
        Self {
            instances,
            versions,
        }
    }
}

pub async fn wait_for_queriers_in_ring(
    ctx: &ServiceContext,
    ring: &Arc<Ring>,
    wait_timeout: Duration,
) -> Result<(), String> {
    let (_tx, mut rx) = mpsc::unbounded_channel::<String>();
    wait_for_queriers_in_ring_with_failures(ctx, ring, wait_timeout, &mut rx).await
}

pub async fn wait_for_queriers_in_ring_with_failures(
    ctx: &ServiceContext,
    ring: &Arc<Ring>,
    wait_timeout: Duration,
    ring_failures: &mut mpsc::UnboundedReceiver<String>,
) -> Result<(), String> {
    let start = tokio::time::Instant::now();
    let deadline = start + wait_timeout;
    let mut ticker = tokio::time::interval(Duration::from_millis(100));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        if maximum_supported_query_plan_version(ring).is_ok() {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(());
        }
        tokio::select! {
            _ = ticker.tick() => {}
            failure = ring_failures.recv() => {
                if let Some(failure) = failure {
                    return Err(format!("querier ring client failed: {failure}"));
                }
            }
            _ = ctx.canceled() => return Ok(()),
        }
    }
}

impl RingService {
    pub fn new(
        ring: Arc<Ring>,
        wait_timeout: Duration,
        logger: Option<Arc<dyn mimir_common::logging::Logger>>,
    ) -> Self {
        let _ = &logger;
        let ring_client = Arc::clone(&ring).into_service();
        let starting_ring = Arc::clone(&ring_client);
        let waiting_ring = Arc::clone(&ring);
        let running_ring = Arc::clone(&ring_client);
        let stopping_ring = Arc::clone(&ring_client);
        let inner = basic_service(
            Some(Box::new(move |ctx| {
                let ring_client = Arc::clone(&starting_ring);
                let waiting_ring = Arc::clone(&waiting_ring);
                Box::pin(async move {
                    start_and_await_running(ctx.child(), ring_client.as_ref())
                        .await
                        .map_err(|err| {
                            ServiceError::failure(format!(
                                "failed to start querier ring client: {err}"
                            ))
                        })?;
                    wait_for_queriers_in_ring(&ctx, &waiting_ring, wait_timeout)
                        .await
                        .map_err(ServiceError::failure)
                })
            })),
            Some(Box::new(move |ctx| {
                let ring_client = Arc::clone(&running_ring);
                Box::pin(async move {
                    loop {
                        match ring_client.state() {
                            State::Failed | State::Terminated => {
                                return Err(ServiceError::failure("querier ring client failed"));
                            }
                            _ => {}
                        }
                        tokio::select! {
                            _ = ctx.canceled() => return Ok(()),
                            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                        }
                    }
                })
            })),
            Some(Box::new(move |_failure| {
                let ring_client = Arc::clone(&stopping_ring);
                Box::pin(async move {
                    stop_and_await_terminated(ServiceContext::background(), ring_client.as_ref())
                        .await
                })
            })),
        );
        Self {
            inner,
            ring,
            ring_client,
            metrics: RingMetrics::new(None),
        }
    }

    pub fn service(&self) -> Arc<ManagedBasicService> {
        Arc::clone(&self.inner)
    }

    pub fn ring_client(&self) -> Arc<ManagedBasicService> {
        Arc::clone(&self.ring_client)
    }

    pub fn ring_service(&self) -> Arc<ManagedBasicService> {
        Arc::clone(&self.inner)
    }

    pub fn from_basic_service(
        service: Arc<mimir_common::services::BasicService>,
        ring: Arc<Ring>,
    ) -> Self {
        let _ = service;
        let ring_client = Arc::clone(&ring).into_service();
        Self {
            inner: ManagedBasicService::new(None, None, None),
            ring,
            ring_client,
            metrics: RingMetrics::new(None),
        }
    }

    pub async fn wait_for_queriers_in_ring(&self, count: usize) -> Result<(), RingError> {
        let ring = self.ring.clone();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            match ring.get_all_healthy(REPORTING) {
                Ok(set) if set.instances.len() >= count => {
                    self.metrics.instances.set(set.instances.len() as f64);
                    return Ok(());
                }
                Ok(_) | Err(RingError::EmptyRing) => {}
                Err(err) => return Err(err),
            }
            if std::time::Instant::now() >= deadline {
                return Err(RingError::EmptyRing);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

impl Service for RingService {
    fn start_async(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.start_async(ctx)
    }
    fn await_running(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.await_running()
    }
    fn await_running_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.await_running_ctx(ctx)
    }
    fn stop_async(&self) {
        self.inner.stop_async();
    }
    fn await_terminated(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.await_terminated()
    }
    fn await_terminated_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.inner.await_terminated_ctx(ctx)
    }
    fn failure_case(&self) -> Option<ServiceError> {
        self.inner.failure_case()
    }
    fn state(&self) -> State {
        self.inner.state()
    }
    fn add_listener(&self, listener: Arc<dyn Listener>) -> ListenerHandle {
        self.inner.add_listener(listener)
    }
}
