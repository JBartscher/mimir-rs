//! Query-scheduler ring configuration and clients.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/schedulerdiscovery/ring.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::{
    basic_service, start_and_await_running, stop_and_await_terminated, FailureWatcher, Service,
    ServiceContext, ServiceError,
};
use mimir_config::duration::GoDuration;
use mimir_config::ingester::{default_hostname, KVStoreConfig};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::kv::{build_kv_client, registerer_with_kv_name, AsRegisterer};
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate,
    InstanceRegisterDelegate, LeaveOnStoppingDelegate,
};
use mimir_ring::ring::replication_strategy::Operation;
use mimir_ring::ring::util::{get_instance_addr, get_instance_port, join_host_port};
use mimir_ring::ring::{ring_desc_codec, Ring, RingError};
use prometheus::Registry;
use serde::{Deserialize, Serialize};

use super::discovery::{DiscoveryService, Instance, Notifications};

pub const RING_KEY: &str = "query-scheduler";
pub const RING_NUM_TOKENS: usize = 1;
pub const RING_NAME: &str = "query-scheduler";
pub const SHARED_OPTION_WITH_RING_CLIENT: &str =
    " When query-scheduler ring-based service discovery is enabled, this option needs be set on query-schedulers, query-frontends and queriers.";

/// Upstream Go name for SHARED_OPTION_WITH_RING_CLIENT, kept for compatibility.
#[allow(non_upper_case_globals)]
pub const sharedOptionWithRingClient: &str = SHARED_OPTION_WITH_RING_CLIENT;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RingConfig {
    pub kvstore: KVStoreConfig,
    pub heartbeat_period: GoDuration,
    pub heartbeat_timeout: GoDuration,
    pub auto_forget_unhealthy_periods: i64,
    pub instance_id: String,
    pub instance_interface_names: Vec<String>,
    pub instance_port: i64,
    pub instance_addr: String,
    pub instance_enable_ipv6: bool,
    /// Injected internally, mirroring Go's yaml:"-" ListenPort.
    #[serde(skip)]
    pub listen_port: i64,
}

impl Default for RingConfig {
    fn default() -> Self {
        Self {
            kvstore: KVStoreConfig::default(),
            heartbeat_period: GoDuration::from_secs(15),
            heartbeat_timeout: GoDuration::from_mins(1),
            auto_forget_unhealthy_periods: 10,
            instance_id: default_hostname(),
            instance_interface_names: mimir_common::netutil::default_instance_interface_names(),
            instance_port: 0,
            instance_addr: String::new(),
            instance_enable_ipv6: false,
            listen_port: 0,
        }
    }
}

impl RingConfig {
    pub fn register_flags(&mut self) {
        self.kvstore.store = "memberlist".to_string();
    }

    /// Mirrors ToBasicLifecyclerConfig.
    pub fn to_basic_lifecycler_config(
        &self,
        listen_port: i64,
    ) -> Result<BasicLifecyclerConfig, String> {
        let instance_addr = get_instance_addr(
            &self.instance_addr,
            &self.instance_interface_names,
            self.instance_enable_ipv6,
        )
        .map_err(|e| e.to_string())?;
        // Explicit argument (Go's ListenPort is set before calling ToBasicLifecyclerConfig).
        let listen_port = if listen_port != 0 {
            listen_port
        } else {
            self.listen_port
        };
        let instance_port = get_instance_port(self.instance_port, listen_port);
        Ok(BasicLifecyclerConfig {
            id: self.instance_id.clone(),
            addr: join_host_port(&instance_addr, &instance_port.to_string()),
            zone: String::new(),
            heartbeat_period: self.heartbeat_period.as_std().unwrap_or(Duration::ZERO),
            heartbeat_timeout: self.heartbeat_timeout.as_std().unwrap_or(Duration::ZERO),
            tokens_observe_period: Duration::ZERO,
            num_tokens: RING_NUM_TOKENS,
            keep_instance_in_the_ring_on_shutdown: false,
            token_generator: None,
            versions: Default::default(),
        })
    }

    /// Mirrors ToRingConfig.
    pub fn to_ring_config(&self) -> mimir_config::ingester::RingConfig {
        let mut rc = mimir_config::ingester::RingConfig {
            kvstore: self.kvstore.clone(),
            heartbeat_timeout: self.heartbeat_timeout,
            replication_factor: 1,
            ..Default::default()
        };
        rc.heartbeat_period = self.heartbeat_period;
        rc
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RingConfigError {
    #[error("{0}")]
    Other(String),
}

pub fn new_ring_lifecycler(
    cfg: RingConfig,
    memberlist_kv: Option<Arc<MemberlistKv>>,
    listen_port: i64,
    reg: Option<&Registry>,
) -> Result<Arc<BasicLifecycler>, RingConfigError> {
    let registerer = reg.map(|r| mimir_ring::kv::Registerer::new(r).wrap_with_prefix("cortex_"));
    let kv_reg = registerer_with_kv_name(registerer.as_ref(), &format!("{RING_NAME}-lifecycler"));
    let store = build_kv_client(
        &cfg.kvstore,
        ring_desc_codec(),
        memberlist_kv,
        kv_reg.as_ref(),
    )
    .map_err(|e| {
        RingConfigError::Other(format!(
            "failed to initialize query-schedulers' KV store: {e}"
        ))
    })?;

    let lifecycler_cfg = cfg.to_basic_lifecycler_config(listen_port).map_err(|e| {
        RingConfigError::Other(format!(
            "failed to build query-schedulers' lifecycler config: {e}"
        ))
    })?;

    let mut delegate: Arc<dyn BasicLifecyclerDelegate> = Arc::new(InstanceRegisterDelegate::new(
        InstanceState::Active,
        RING_NUM_TOKENS,
    ));
    delegate = Arc::new(LeaveOnStoppingDelegate::new(delegate));
    if cfg.auto_forget_unhealthy_periods > 0 {
        let timeout = Duration::from_nanos(
            (cfg.auto_forget_unhealthy_periods as u64)
                .saturating_mul(cfg.heartbeat_timeout.0.max(0) as u64),
        );
        delegate = Arc::new(AutoForgetDelegate::new(timeout, delegate));
    }

    Ok(BasicLifecycler::new(
        lifecycler_cfg,
        RING_NAME,
        RING_KEY,
        store,
        delegate,
        registerer.as_ref().map(|r| r as &dyn AsRegisterer),
    ))
}

#[allow(non_snake_case)]
pub fn NewRingLifecyclerWithMemberlist(
    cfg: RingConfig,
    memberlist_kv: Option<Arc<MemberlistKv>>,
    reg: Option<&Registry>,
) -> Result<Arc<BasicLifecycler>, RingConfigError> {
    new_ring_lifecycler(cfg, memberlist_kv, 0, reg)
}

/// Upstream Go name, kept for compatibility.
#[allow(non_snake_case)]
pub fn NewRingLifecycler(
    cfg: RingConfig,
    reg: Option<&Registry>,
) -> Result<Arc<BasicLifecycler>, RingConfigError> {
    new_ring_lifecycler(cfg, None, 0, reg)
}

pub fn new_ring_client(
    cfg: RingConfig,
    component: String,
    memberlist_kv: Option<Arc<MemberlistKv>>,
    reg: Option<&Registry>,
) -> Result<Arc<Ring>, RingConfigError> {
    NewRingClientWithMemberlist(cfg, component, memberlist_kv, reg)
}

#[allow(non_snake_case)]
pub fn NewRingClientWithMemberlist(
    cfg: RingConfig,
    component: String,
    memberlist_kv: Option<Arc<MemberlistKv>>,
    reg: Option<&Registry>,
) -> Result<Arc<Ring>, RingConfigError> {
    let registerer = reg.map(|r| mimir_ring::kv::Registerer::new(r).wrap_with_prefix("cortex_"));
    Ring::new(
        &cfg.to_ring_config(),
        &component,
        RING_KEY,
        memberlist_kv,
        registerer.as_ref().map(|r| r as &dyn AsRegisterer),
    )
    .map_err(|e| {
        RingConfigError::Other(format!(
            "failed to initialize query-schedulers' ring client: {e}"
        ))
    })
}

/// Upstream Go name, kept for compatibility.
#[allow(non_snake_case)]
pub fn NewRingClient(
    cfg: RingConfig,
    component: String,
    reg: Option<&Registry>,
) -> Result<Arc<Ring>, RingConfigError> {
    new_ring_client(cfg, component, None, reg)
}

pub(crate) fn new_ring_service(
    cfg: super::config::Config,
    memberlist_kv: Option<Arc<MemberlistKv>>,
    component: String,
    receiver: Arc<dyn Notifications>,
    registry: Option<&Registry>,
) -> Result<DiscoveryService, String> {
    let ring =
        new_ring_client(cfg.ring, component, memberlist_kv, registry).map_err(|e| e.to_string())?;
    Ok(new_ring_discovery_service(
        ring,
        cfg.max_used_instances,
        receiver,
    ))
}

fn new_ring_discovery_service(
    ring: Arc<Ring>,
    max_used_instances: i64,
    receiver: Arc<dyn Notifications>,
) -> DiscoveryService {
    let ring_service: Arc<dyn Service> = ring.clone().into_service();
    let watcher = Arc::new(FailureWatcher::new());
    watcher.watch_service(&ring_service);
    let ring_for_start = ring_service.clone();
    let service = basic_service(
        Some(Box::new(move |ctx| {
            let service = ring_for_start.clone();
            Box::pin(async move {
                start_and_await_running(ctx, service.as_ref())
                    .await
                    .map_err(|e| ServiceError::failure(format!("failed to start ring client: {e}")))
            })
        })),
        Some(Box::new(move |ctx| {
            let ring = ring.clone();
            let receiver = receiver.clone();
            let watcher = watcher.clone();
            Box::pin(async move {
                let mut notified = HashMap::new();
                let mut ticker = tokio::time::interval(Duration::from_secs(5));
                loop {
                    tokio::select! {
                        _ = ctx.canceled() => return Ok(()),
                        Some(err) = watcher.recv() => return Err(ServiceError::failure(format!("a subservice of ring-based service discovery has failed: {err}"))),
                        _ = ticker.tick() => notify_ring_changes(&ring, max_used_instances, receiver.as_ref(), &mut notified),
                    }
                }
            })
        })),
        Some(Box::new(move |_failure| {
            let service = ring_service.clone();
            Box::pin(async move {
                stop_and_await_terminated(ServiceContext::background(), service.as_ref())
                    .await
                    .map_err(|e| ServiceError::failure(format!("failed to stop ring client: {e}")))
            })
        })),
    );
    DiscoveryService::new(service)
}

fn notify_ring_changes(
    ring: &Ring,
    max_used_instances: i64,
    receiver: &dyn Notifications,
    notified: &mut HashMap<String, Instance>,
) {
    const ACTIVE: Operation = Operation::new(&[InstanceState::Active], &[]);
    let instances = match ring.get_all_healthy(ACTIVE) {
        Ok(all) => all.instances,
        Err(RingError::EmptyRing) => Vec::new(),
        Err(_) => return,
    };
    let current = select_instances(instances, max_used_instances);
    for (address, instance) in &current {
        if !notified.contains_key(address) {
            receiver.instance_added(instance.clone());
        }
    }
    for (address, instance) in &current {
        if notified.get(address).is_some_and(|old| old != instance) {
            receiver.instance_changed(instance.clone());
        }
    }
    for (address, instance) in notified.iter() {
        if !current.contains_key(address) {
            receiver.instance_removed(instance.clone());
        }
    }
    *notified = current;
}

fn select_instances(
    mut instances: Vec<InstanceDesc>,
    max_used_instances: i64,
) -> HashMap<String, Instance> {
    let limit = usize::try_from(max_used_instances)
        .ok()
        .filter(|n| *n > 0)
        .unwrap_or(usize::MAX);
    if instances.len() > limit {
        instances.sort_unstable_by(|a, b| a.addr.cmp(&b.addr));
    }
    let mut selected = HashMap::with_capacity(instances.len());
    for (i, instance) in instances.into_iter().enumerate() {
        selected.entry(instance.addr.clone()).or_insert(Instance {
            address: instance.addr,
            in_use: i < limit,
        });
    }
    selected
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{events, expect};
    use super::super::{new_with_memberlist_and_registry, Config, MODE_RING};
    use super::*;
    use mimir_proto::ringpb::Desc;
    use mimir_ring::kv::inmemory::InMemoryKv;
    use mimir_ring::ring::{replication_strategy::DefaultReplicationStrategy, RingSettings};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn member(address: &str, state: InstanceState) -> InstanceDesc {
        InstanceDesc {
            addr: address.into(),
            state: state as i32,
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64,
            ..Default::default()
        }
    }

    fn descriptor(entries: Vec<InstanceDesc>) -> Desc {
        Desc {
            ingesters: entries.into_iter().map(|i| (i.addr.clone(), i)).collect(),
        }
    }

    fn settings() -> RingSettings {
        RingSettings::from(&RingConfig::default().to_ring_config())
    }

    #[tokio::test]
    async fn ring_reconciles_active_members_including_last_removal() {
        let ring = Ring::from_desc(
            settings(),
            descriptor(vec![
                member("A", InstanceState::Active),
                member("B", InstanceState::Leaving),
                member("C", InstanceState::Pending),
            ]),
            Arc::new(DefaultReplicationStrategy),
        )
        .unwrap();
        let (receiver, mut rx) = events();
        let mut notified = HashMap::new();
        notify_ring_changes(&ring, 0, receiver.as_ref(), &mut notified);
        expect(&mut rx, "add", "A", true).await;
        assert!(rx.try_recv().is_err());
        ring.update_ring_state(Desc::default());
        notify_ring_changes(&ring, 0, receiver.as_ref(), &mut notified);
        expect(&mut rx, "remove", "A", true).await;
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn capped_selection_keeps_unsorted_standbys() {
        let selected = select_instances(
            vec![
                member("B", InstanceState::Active),
                member("A", InstanceState::Active),
            ],
            1,
        );
        assert!(selected["A"].in_use);
        assert!(!selected["B"].in_use);
    }

    #[tokio::test]
    async fn discovery_shutdown_releases_started_ring_watcher() {
        let store = Arc::new(InMemoryKv::new(ring_desc_codec()));
        store
            .put_any(
                RING_KEY,
                &descriptor(vec![member("A", InstanceState::Active)]),
            )
            .await
            .unwrap();
        let ring = Ring::with_store_and_strategy(
            settings(),
            RING_NAME,
            RING_KEY,
            store,
            Arc::new(DefaultReplicationStrategy),
            None,
        )
        .unwrap();
        let weak = Arc::downgrade(&ring);
        let (receiver, mut rx) = events();
        let discovery = new_ring_discovery_service(ring, 0, receiver);
        let ctx = ServiceContext::background();
        start_and_await_running(ctx.clone(), &discovery)
            .await
            .unwrap();
        expect(&mut rx, "add", "A", true).await;
        stop_and_await_terminated(ctx, &discovery).await.unwrap();
        drop(discovery);
        assert!(
            weak.upgrade().is_none(),
            "started KV watcher still owns ring"
        );
    }

    #[tokio::test]
    async fn ring_metrics_use_callers_registry_prefix_and_component() {
        let mut cfg = Config {
            service_discovery_mode: MODE_RING.into(),
            ..Config::default()
        };
        cfg.ring.kvstore.store = "inmemory".into();
        cfg.ring.kvstore.prefix = "test/discovery_metrics/".into();
        let store = InMemoryKv::shared_with_codec(ring_desc_codec());
        store
            .put_any(
                &format!("{}{RING_KEY}", cfg.ring.kvstore.prefix),
                &descriptor(vec![member("A", InstanceState::Active)]),
            )
            .await
            .unwrap();
        let registry = Registry::new();
        let (receiver, mut rx) = events();
        let service = new_with_memberlist_and_registry(
            cfg,
            None,
            String::new(),
            Duration::ZERO,
            "query-frontend".into(),
            receiver,
            Some(&registry),
        )
        .unwrap();
        let ctx = ServiceContext::background();
        start_and_await_running(ctx.clone(), &service)
            .await
            .unwrap();
        expect(&mut rx, "add", "A", true).await;
        let families = registry.gather();
        let members = families
            .iter()
            .find(|f| f.get_name() == "cortex_ring_members")
            .unwrap();
        assert!(members.get_metric().iter().any(|m| {
            let labels = m.get_label();
            labels.iter().any(|l| {
                l.get_name() == "name" && l.get_value() == "query-frontend-query-scheduler-client"
            }) && labels
                .iter()
                .any(|l| l.get_name() == "state" && l.get_value() == "ACTIVE")
                && m.get_gauge().get_value() == 1.0
        }));
        stop_and_await_terminated(ctx, &service).await.unwrap();
    }
}
