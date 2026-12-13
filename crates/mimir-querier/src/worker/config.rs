//! Querier worker configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/worker/worker.go.

use std::time::Duration;

use mimir_proto::grpcclient::{Config as GrpcClientConfig, FlagSpec};
use mimir_scheduler::schedulerdiscovery::Config as SchedulerDiscoveryConfig;

#[derive(Debug, Clone)]
pub struct QueryFrontendClientConfig {
    pub config: GrpcClientConfig,
    pub health_check_grace_period: Duration,
}

impl Default for QueryFrontendClientConfig {
    fn default() -> Self {
        Self {
            config: GrpcClientConfig::default(),
            health_check_grace_period: Duration::ZERO,
        }
    }
}

impl QueryFrontendClientConfig {
    pub fn register_flags_with_prefix(&mut self, prefix: &str) -> Vec<FlagSpec> {
        let mut flags = self.config.register_flags_with_prefix(prefix);
        flags.push(FlagSpec {
            name: format!("{prefix}.health-check-grace-period"),
            usage: "The grace period for health checks. If a query-frontend connection consistently fails health checks for this period, any open connections are closed. The querier will attempt to reconnect to the query-frontend if a subsequent request is received from it. Set to 0 to immediately remove query-frontend connections on the first health check failure.".to_string(),
        });
        flags
    }

    pub fn validate(&self) -> Result<(), String> {
        self.config.validate()
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub scheduler_address: String,
    pub dns_lookup_period: Duration,
    pub querier_id: String,
    pub query_frontend_grpc_client_config: QueryFrontendClientConfig,
    pub query_scheduler_grpc_client_config: GrpcClientConfig,
    pub max_concurrent_requests: usize,
    pub query_scheduler_discovery: SchedulerDiscoveryConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            scheduler_address: String::new(),
            dns_lookup_period: Duration::from_secs(10),
            querier_id: String::new(),
            query_frontend_grpc_client_config: QueryFrontendClientConfig::default(),
            query_scheduler_grpc_client_config: GrpcClientConfig::default(),
            max_concurrent_requests: 0,
            query_scheduler_discovery: SchedulerDiscoveryConfig::default(),
        }
    }
}

impl Config {
    pub fn register_flags(&mut self) -> Vec<FlagSpec> {
        self.query_frontend_grpc_client_config
            .config
            .custom_compressors = vec!["s2".to_string()];
        self.query_scheduler_grpc_client_config.custom_compressors = vec!["s2".to_string()];
        let mut flags = vec![
            FlagSpec {
                name: "querier.scheduler-address".to_string(),
                usage: "Address of the query-scheduler component, in host:port format. The host should resolve to all query-scheduler instances. This option should be set only when query-scheduler component is in use and -query-scheduler.service-discovery-mode is set to 'dns'.".to_string(),
            },
            FlagSpec {
                name: "querier.dns-lookup-period".to_string(),
                usage: "How often to query DNS for query-frontend or query-scheduler address.".to_string(),
            },
            FlagSpec {
                name: "querier.id".to_string(),
                usage: "Querier ID, sent to the query-frontend to identify requests from the same querier. Defaults to hostname.".to_string(),
            },
        ];
        flags.extend(
            self.query_frontend_grpc_client_config
                .register_flags_with_prefix("querier.frontend-client"),
        );
        flags.extend(
            self.query_scheduler_grpc_client_config
                .register_flags_with_prefix("querier.scheduler-client"),
        );
        flags
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.query_scheduler_discovery.mode() == "ring" && !self.scheduler_address.is_empty() {
            return Err("scheduler address cannot be specified when query-scheduler service discovery mode is set to 'ring'".to_string());
        }
        self.query_frontend_grpc_client_config.validate()?;
        self.query_scheduler_grpc_client_config.validate()?;
        Ok(())
    }

    pub fn is_scheduler_configured(&self) -> bool {
        !self.scheduler_address.is_empty() || self.query_scheduler_discovery.mode() == "ring"
    }

    pub fn register_defaults(&mut self) {
        self.query_frontend_grpc_client_config.config = GrpcClientConfig::default();
        self.query_scheduler_grpc_client_config = GrpcClientConfig::default();
        self.dns_lookup_period = Duration::from_secs(10);
    }
}
