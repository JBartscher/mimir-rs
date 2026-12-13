//! Ported from github.com/grafana/mimir/pkg/storegateway/gateway_ring.go

#![allow(non_upper_case_globals)]

use std::collections::HashMap;
use std::time::{Duration, SystemTime};

use mimir_config::GoDuration;
use mimir_proto::ringpb::InstanceState;
use mimir_ring::kv::{build_kv_client, KvClient, KvError};
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate,
    InstanceRegisterDelegate, LeaveOnStoppingDelegate, TokensPersistencyDelegate,
};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_strategy::{
    IgnoreUnhealthyInstancesReplicationStrategy, Operation,
};
use mimir_ring::ring::util::{get_instance_addr, get_instance_port, join_host_port};
use mimir_ring::ring::{Ring, RingSettings};

pub const RING_KEY: &str = "store-gateway";
pub const RING_NAME_FOR_SERVER: &str = "store-gateway";
pub const RING_NAME_FOR_CLIENT: &str = "store-gateway-client";
pub const RING_FLAGS_PREFIX: &str = "store-gateway.sharding-ring.";
pub const RING_NUM_TOKENS_DEFAULT: usize = 512;

pub const BlocksOwnerSync: Operation = Operation::new(
    &[
        InstanceState::Joining,
        InstanceState::Active,
        InstanceState::Leaving,
    ],
    &[],
);

pub const BlocksOwnerRead: Operation = Operation::new(&[InstanceState::Active], &[]);

pub const BlocksRead: Operation =
    Operation::new(&[InstanceState::Active], &[InstanceState::Joining]);

#[derive(Clone, Debug, PartialEq)]
pub struct KVStoreConfig {
    pub store: String,
    pub prefix: String,
    pub consul: mimir_config::ingester::ConsulConfig,
    pub etcd: mimir_config::ingester::EtcdConfig,
    pub multi: mimir_config::ingester::MultiKVConfig,
}

impl Default for KVStoreConfig {
    fn default() -> Self {
        Self {
            store: "memberlist".to_string(),
            prefix: "collectors/".to_string(),
            consul: mimir_config::ingester::ConsulConfig::default(),
            etcd: mimir_config::ingester::EtcdConfig::default(),
            multi: mimir_config::ingester::MultiKVConfig::default(),
        }
    }
}

impl From<&KVStoreConfig> for mimir_config::ingester::KVStoreConfig {
    fn from(cfg: &KVStoreConfig) -> Self {
        Self {
            store: cfg.store.clone(),
            prefix: cfg.prefix.clone(),
            consul: cfg.consul.clone(),
            etcd: cfg.etcd.clone(),
            multi: cfg.multi.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RingConfig {
    pub kvstore: KVStoreConfig,
    pub heartbeat_period: Duration,
    pub heartbeat_timeout: Duration,
    pub auto_forget_enabled: bool,
    pub auto_forget_unhealthy_periods: i64,
    pub replication_factor: i64,
    pub tokens_file_path: String,
    pub num_tokens: i64,
    pub zone_awareness_enabled: bool,
    pub excluded_zones: Vec<String>,
    pub wait_stability_min_duration: Duration,
    pub wait_stability_max_duration: Duration,
    pub instance_id: String,
    pub instance_interface_names: Vec<String>,
    pub instance_port: i64,
    pub instance_addr: String,
    pub instance_enable_ipv6: bool,
    pub instance_availability_zone: String,
    pub unregister_on_shutdown: bool,
    pub listen_port: i64,
    pub ring_check_period: Duration,
}

impl Default for RingConfig {
    fn default() -> Self {
        Self {
            kvstore: KVStoreConfig::default(),
            heartbeat_period: Duration::from_secs(15),
            heartbeat_timeout: Duration::from_secs(60),
            auto_forget_enabled: true,
            auto_forget_unhealthy_periods: 10,
            replication_factor: 3,
            tokens_file_path: String::new(),
            num_tokens: RING_NUM_TOKENS_DEFAULT as i64,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            wait_stability_min_duration: Duration::ZERO,
            wait_stability_max_duration: Duration::from_secs(5 * 60),
            instance_id: mimir_config::ingester::default_hostname(),
            instance_interface_names: mimir_common::netutil::default_instance_interface_names(),
            instance_port: 0,
            instance_addr: String::new(),
            instance_enable_ipv6: false,
            instance_availability_zone: String::new(),
            unregister_on_shutdown: true,
            listen_port: 0,
            ring_check_period: Duration::from_secs(5),
        }
    }
}

impl RingConfig {
    pub fn to_ring_config(&self) -> RingSettings {
        RingSettings {
            heartbeat_timeout: self.heartbeat_timeout,
            replication_factor: self.replication_factor.max(0) as usize,
            zone_awareness_enabled: self.zone_awareness_enabled,
            excluded_zones: self.excluded_zones.clone(),
            subring_cache_disabled: true,
        }
    }

    pub fn to_lifecycler_config(&self) -> Result<BasicLifecyclerConfig, String> {
        let instance_addr = get_instance_addr(
            &self.instance_addr,
            &self.instance_interface_names,
            self.instance_enable_ipv6,
        )
        .map_err(|e| e.to_string())?;
        let instance_port = get_instance_port(self.instance_port, self.listen_port);
        Ok(BasicLifecyclerConfig {
            id: self.instance_id.clone(),
            addr: join_host_port(&instance_addr, &instance_port.to_string()),
            zone: self.instance_availability_zone.clone(),
            heartbeat_period: self.heartbeat_period,
            heartbeat_timeout: self.heartbeat_timeout,
            tokens_observe_period: Duration::ZERO,
            num_tokens: self.num_tokens.max(0) as usize,
            keep_instance_in_the_ring_on_shutdown: !self.unregister_on_shutdown,
            token_generator: None,
            versions: HashMap::new(),
        })
    }

    pub fn ring_client(
        &self,
        registerer: Option<&prometheus::Registry>,
    ) -> Result<std::sync::Arc<dyn KvClient>, KvError> {
        let cfg: mimir_config::ingester::KVStoreConfig = (&self.kvstore).into();
        build_kv_client(&cfg, ring_desc_codec(), None, registerer)
    }

    pub fn build_lifecycler(
        &self,
        store: std::sync::Arc<dyn KvClient>,
        registerer: Option<&prometheus::Registry>,
    ) -> Result<std::sync::Arc<BasicLifecycler>, String> {
        let lifecycler_cfg = self.to_lifecycler_config()?;
        let mut delegate: std::sync::Arc<dyn BasicLifecyclerDelegate> = std::sync::Arc::new(
            InstanceRegisterDelegate::new(InstanceState::Joining, lifecycler_cfg.num_tokens),
        );
        delegate = std::sync::Arc::new(LeaveOnStoppingDelegate::new(delegate));
        delegate = std::sync::Arc::new(TokensPersistencyDelegate::new(
            self.tokens_file_path.clone(),
            InstanceState::Joining,
            delegate,
        ));
        if self.auto_forget_enabled && self.auto_forget_unhealthy_periods > 0 {
            delegate = std::sync::Arc::new(AutoForgetDelegate::new(
                Duration::from_secs(
                    (self.auto_forget_unhealthy_periods.max(0) as u64)
                        .saturating_mul(self.heartbeat_timeout.as_secs()),
                ),
                delegate,
            ));
        }

        let ring_name = self.ring_name();
        let ring_key = self.ring_key();
        Ok(BasicLifecycler::new(
            lifecycler_cfg,
            &ring_name,
            &ring_key,
            store,
            delegate,
            registerer.map(|r| r as &dyn mimir_ring::kv::AsRegisterer),
        ))
    }

    pub fn build_ring(
        &self,
        store: std::sync::Arc<dyn KvClient>,
        registerer: Option<&prometheus::Registry>,
    ) -> Result<std::sync::Arc<Ring>, String> {
        self.build_ring_with_name(store, registerer, &self.ring_name(), &self.ring_key())
    }

    pub fn build_ring_with_name(
        &self,
        store: std::sync::Arc<dyn KvClient>,
        registerer: Option<&prometheus::Registry>,
        ring_name: &str,
        ring_key: &str,
    ) -> Result<std::sync::Arc<Ring>, String> {
        let settings = self.to_ring_config();
        // Go: NewWithStoreClientAndStrategy(..., prometheus.WrapRegistererWithPrefix("cortex_", reg), ...).
        let registerer = registerer.map(|r| {
            mimir_ring::kv::Registerer::new(r).wrap_with_prefix("cortex_")
        });
        Ring::with_store_and_strategy(
            settings,
            ring_name,
            ring_key,
            store,
            std::sync::Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
            registerer
                .as_ref()
                .map(|r| r as &dyn mimir_ring::kv::AsRegisterer),
        )
        .map_err(|e| e.to_string())
    }

    pub fn ring_name(&self) -> String {
        RING_NAME_FOR_SERVER.to_string()
    }

    pub fn ring_key(&self) -> String {
        RING_KEY.to_string()
    }
}

#[allow(dead_code)]
fn _is_heartbeat_healthy(
    instance: &mimir_proto::ringpb::InstanceDesc,
    timeout: Duration,
    now: SystemTime,
) -> bool {
    mimir_ring::ring::model::InstanceDescExt::is_heartbeat_healthy(instance, timeout, now)
}

#[allow(dead_code)]
fn _go_duration_zero() -> GoDuration {
    GoDuration::ZERO
}
