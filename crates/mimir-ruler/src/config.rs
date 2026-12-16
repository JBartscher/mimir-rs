//! Ruler configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/ruler.go and
//! github.com/grafana/mimir/pkg/ruler/rulestore/config.go.

use std::time::Duration;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Config {
    pub external_url: String,
    pub evaluation_interval: Duration,
    pub poll_interval: Duration,
    pub rule_path: String,
    pub alertmanager_refresh_interval: Duration,
    pub notification_queue_capacity: usize,
    pub max_notification_batch_size: usize,
    pub notification_timeout: Duration,
    pub outage_tolerance: Duration,
    pub for_grace_period: Duration,
    pub resend_delay: Duration,
    pub enable_api: bool,
    pub enabled_tenants: Vec<String>,
    pub disabled_tenants: Vec<String>,
    pub enable_query_stats: bool,
    pub rule_evaluation_write_enabled: bool,
    pub tenant_federation: TenantFederationConfig,
    pub outbound_sync_queue_poll_interval: Duration,
    pub inbound_sync_queue_poll_interval: Duration,
    pub ring_change_debounce: Duration,
    pub ring_change_max_debounce: Duration,
    pub max_independent_rule_evaluation_concurrency: i64,
    pub independent_rule_evaluation_concurrency_min_duration_percentage: f64,
    pub ring: RingConfig,
    pub query_frontend: QueryFrontendConfig,
    pub distributor: DistributorConfig,
    #[serde(default)]
    pub ruler_client: GrpcClientConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            external_url: String::new(),
            evaluation_interval: Duration::from_secs(60),
            poll_interval: Duration::from_secs(600),
            rule_path: "./data-ruler/".into(),
            alertmanager_refresh_interval: Duration::from_secs(60),
            notification_queue_capacity: 10_000,
            max_notification_batch_size: 256,
            notification_timeout: Duration::from_secs(10),
            outage_tolerance: Duration::from_secs(3600),
            for_grace_period: Duration::from_secs(120),
            resend_delay: Duration::from_secs(300),
            enable_api: true,
            enabled_tenants: Vec::new(),
            disabled_tenants: Vec::new(),
            enable_query_stats: false,
            rule_evaluation_write_enabled: true,
            tenant_federation: TenantFederationConfig::default(),
            outbound_sync_queue_poll_interval: Duration::from_secs(10),
            inbound_sync_queue_poll_interval: Duration::from_secs(10),
            ring_change_debounce: Duration::ZERO,
            ring_change_max_debounce: Duration::from_secs(15),
            max_independent_rule_evaluation_concurrency: 0,
            independent_rule_evaluation_concurrency_min_duration_percentage: 50.0,
            ring: RingConfig::default(),
            query_frontend: QueryFrontendConfig::default(),
            distributor: DistributorConfig::default(),
            ruler_client: GrpcClientConfig::default(),
        }
    }
}

impl Config {
    pub fn validate(&self, tenant_shard_size: i64) -> Result<(), String> {
        if tenant_shard_size < 0 {
            return Err(
                "invalid tenant shard size, the value must be greater or equal to 0".into(),
            );
        }
        self.query_frontend.validate()?;
        if self.rule_evaluation_write_enabled {
            self.distributor.validate()?;
        }
        if self.independent_rule_evaluation_concurrency_min_duration_percentage < 0.0 {
            return Err("invalid tenant minimum duration percentage for rule evaluation concurrency, the value must be greater or equal to 0".into());
        }
        if self.ring_change_debounce >= self.ring_change_max_debounce {
            return Err(
                "invalid ring change debounce, the value must be less than the ring change max debounce"
                    .into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TenantFederationConfig {
    pub enabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RingConfig {
    pub instance_id: String,
    pub instance_addr: String,
    pub instance_port: u16,
    pub instance_interface_names: Vec<String>,
    pub instance_enable_ipv6: bool,
    pub num_tokens: usize,
    pub auto_forget_unhealthy_periods: usize,
    pub replication_factor: usize,
    pub heartbeat_period: Duration,
    pub heartbeat_timeout: Duration,
}

impl Default for RingConfig {
    fn default() -> Self {
        Self {
            instance_id: String::new(),
            instance_addr: String::new(),
            instance_port: 0,
            instance_interface_names: mimir_common::netutil::default_instance_interface_names(),
            instance_enable_ipv6: false,
            num_tokens: 128,
            auto_forget_unhealthy_periods: 2,
            replication_factor: 1,
            heartbeat_period: Duration::from_secs(15),
            heartbeat_timeout: Duration::from_secs(60),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GrpcClientConfig {
    pub max_recv_msg_size: usize,
    pub max_send_msg_size: usize,
    pub grpc_compression: String,
    pub initial_stream_window_size: u32,
    pub initial_connection_window_size: u32,
    pub connect_timeout: Duration,
    pub keepalive_time: Duration,
    pub keepalive_timeout: Duration,
    /// `cluster_validation.label`, sent as the `x-cluster` metadata when set.
    pub cluster_validation_label: String,
    pub tls_enabled: bool,
    #[serde(default)]
    pub tls_cert_path: String,
    #[serde(default)]
    pub tls_key_path: String,
    #[serde(default)]
    pub tls_ca_path: String,
    #[serde(default)]
    pub tls_server_name: String,
    #[serde(default)]
    pub tls_insecure_skip_verify: bool,
    #[serde(default)]
    pub tls_cipher_suites: String,
    #[serde(default)]
    pub tls_min_version: String,
}

impl Default for GrpcClientConfig {
    fn default() -> Self {
        let d = mimir_common::grpc::GrpcClientSettings::default();
        Self {
            max_recv_msg_size: d.max_recv_msg_size,
            max_send_msg_size: d.max_send_msg_size,
            grpc_compression: String::new(),
            initial_stream_window_size: d.initial_stream_window_size,
            initial_connection_window_size: d.initial_connection_window_size,
            connect_timeout: d.connect_timeout,
            keepalive_time: d.keepalive_time,
            keepalive_timeout: d.keepalive_timeout,
            cluster_validation_label: String::new(),
            tls_enabled: false,
            tls_cert_path: String::new(),
            tls_key_path: String::new(),
            tls_ca_path: String::new(),
            tls_server_name: String::new(),
            tls_insecure_skip_verify: false,
            tls_cipher_suites: String::new(),
            tls_min_version: String::new(),
        }
    }
}

impl GrpcClientConfig {
    pub fn to_grpc_client_settings(&self) -> mimir_common::grpc::GrpcClientSettings {
        mimir_common::grpc::GrpcClientSettings {
            max_recv_msg_size: self.max_recv_msg_size,
            max_send_msg_size: self.max_send_msg_size,
            grpc_compression: self.grpc_compression.clone(),
            initial_stream_window_size: self.initial_stream_window_size,
            initial_connection_window_size: self.initial_connection_window_size,
            connect_timeout: self.connect_timeout,
            keepalive_time: self.keepalive_time,
            keepalive_timeout: self.keepalive_timeout,
            tls_enabled: self.tls_enabled,
            tls_cert_path: self.tls_cert_path.clone(),
            tls_key_path: self.tls_key_path.clone(),
            tls_ca_path: self.tls_ca_path.clone(),
            tls_server_name: self.tls_server_name.clone(),
            tls_insecure_skip_verify: self.tls_insecure_skip_verify,
            tls_cipher_suites: self.tls_cipher_suites.clone(),
            tls_min_version: self.tls_min_version.clone(),
        }
    }

    pub fn build_endpoint(
        &self,
        address: &str,
    ) -> Result<mimir_common::grpc::GrpcEndpoint, String> {
        self.to_grpc_client_settings().connect(address)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryFrontendConfig {
    pub address: String,
    pub query_result_response_format: String,
    pub max_retries_rate: f64,
    pub enable_rule_detail_headers: bool,
    #[serde(default)]
    pub grpc_client_config: GrpcClientConfig,
}

impl Default for QueryFrontendConfig {
    fn default() -> Self {
        Self {
            address: String::new(),
            query_result_response_format: "protobuf".into(),
            max_retries_rate: 170.0,
            enable_rule_detail_headers: false,
            grpc_client_config: GrpcClientConfig::default(),
        }
    }
}

impl QueryFrontendConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !matches!(
            self.query_result_response_format.as_str(),
            "json" | "protobuf"
        ) {
            return Err(format!(
                "unknown query result response format '{}'. Supported values: json, protobuf",
                self.query_result_response_format
            ));
        }
        if self.address.starts_with("dns://") && !self.address.starts_with("dns:///") {
            return Err(format!(
                r#"address must have "dns:///" prefix when using GRPC service discovery, got: {:?}"#,
                self.address
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DistributorConfig {
    pub address: String,
    pub remote_timeout: Duration,
    pub grpc_client_config: GrpcClientConfig,
    pub backoff_min_period: Duration,
    pub backoff_max_period: Duration,
    pub backoff_max_retries: usize,
}

impl Default for DistributorConfig {
    fn default() -> Self {
        Self {
            address: String::new(),
            remote_timeout: Duration::from_secs(10),
            grpc_client_config: GrpcClientConfig::default(),
            backoff_min_period: Duration::from_millis(100),
            backoff_max_period: Duration::from_secs(10),
            backoff_max_retries: 10,
        }
    }
}

impl DistributorConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !matches!(
            self.grpc_client_config.grpc_compression.as_str(),
            "" | "gzip" | "snappy" | "s2"
        ) {
            return Err(format!(
                "ruler's distributor client gRPC settings: compression type {:?} has no payload-size bound",
                self.grpc_client_config.grpc_compression
            ));
        }
        if self.address.is_empty() {
            return Ok(());
        }
        if self.address.starts_with("http://") || self.address.starts_with("https://") {
            return Err(format!(
                "ruler's distributor client address must be a gRPC address, got HTTP(S) address: {:?}",
                self.address
            ));
        }
        if self.address.starts_with("dns://") && !self.address.starts_with("dns:///") {
            return Err(format!(
                r#"ruler's distributor client address must have "dns:///" prefix when using gRPC service discovery, got: {:?}"#,
                self.address
            ));
        }
        if self.remote_timeout.is_zero() {
            return Err("remote timeout must be greater than 0".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RuleStoreConfig {
    pub backend: String,
    pub local_directory: String,
    #[serde(skip)]
    pub non_yaml_only: usize,
}

impl RuleStoreConfig {
    pub fn is_defaults(&self) -> bool {
        self.backend.is_empty() && self.local_directory.is_empty()
    }
}
