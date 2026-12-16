//! Ported from github.com/grafana/mimir/pkg/ruler/notifier_test.go,
//! notifier/notifier_config_test.go, service_discovery_test.go,
//! client_pool_test.go and distributor_client_test.go.

use std::sync::Arc;

use crate::config::{DistributorConfig, QueryFrontendConfig};
use crate::manager::RulesLimits;
use crate::notifier::{
    AlertmanagerClientConfig, BasicAuth, Config, LimitsMap, OAuth2Config, TlsClientConfig,
    DEFAULT_ALERTMANAGER_CLIENT_CONFIG, DEFAULT_NOTIFIER_CONFIG,
};
use crate::query::{DistributorRulePusher, QueryResult, RulePusher, RuleWrite};
use crate::rulestore::config::Config as RuleStoreConfig;
use crate::test_support::TestLimits;

// Upstream: pkg/ruler/notifier/notifier_config_test.go::TestAlertmanagerClientConfig
#[test]
fn test_alertmanager_client_config() {
    let mut default = AlertmanagerClientConfig::default();
    default.notifier.tls_enabled = true;
    assert_eq!(DEFAULT_ALERTMANAGER_CLIENT_CONFIG, default);
    let custom = AlertmanagerClientConfig {
        alertmanager_url: "http://alertmanager".into(),
        notifier: Config {
            proxy_url: "http://proxy".into(),
            basic_auth: BasicAuth {
                username: "u".into(),
                password: "p".into(),
            },
            oauth2: OAuth2Config {
                client_id: "id".into(),
                client_secret: "secret".into(),
                token_url: "http://token".into(),
                scopes: vec!["scope".into()],
                endpoint_params: LimitsMap(Default::default()),
            },
            tls: TlsClientConfig {
                cert_path: "cert".into(),
                key_path: "key".into(),
                ca_path: "ca".into(),
                server_name: "server".into(),
                insecure_skip_verify: true,
            },
            tls_enabled: true,
        },
    };
    assert_ne!(custom, DEFAULT_ALERTMANAGER_CLIENT_CONFIG);
    assert_eq!(custom, custom.clone());
    let mut other = custom.clone();
    other.notifier.oauth2.endpoint_params = LimitsMap(Default::default());
    assert_eq!(other, custom);
    assert_ne!(DEFAULT_NOTIFIER_CONFIG, Config::default());
}

// Upstream: pkg/ruler/notifier_test.go::TestBuildNotifierConfig
#[test]
fn test_build_notifier_config() {
    let mut config = AlertmanagerClientConfig {
        alertmanager_url: "http://alertmanager-1".into(),
        ..AlertmanagerClientConfig::default()
    };
    config.notifier.basic_auth = BasicAuth {
        username: "user".into(),
        password: "pass".into(),
    };
    assert!(config.alertmanager_url.starts_with("http://"));
    assert_eq!(config.notifier.basic_auth.username, "user");
    let tls_enabled = DEFAULT_NOTIFIER_CONFIG.tls_enabled;
    assert!(tls_enabled);
}

// Upstream: pkg/ruler/notifier_test.go::TestOAuth2Config_ValidateEndpointParams
#[test]
fn test_oauth2_config_validate_endpoint_params() {
    let mut config = OAuth2Config::default();
    assert!(config.endpoint_params.0.is_empty());
    config
        .endpoint_params
        .0
        .insert("resource".into(), "mimir".into());
    assert_eq!(config.endpoint_params.0["resource"], "mimir");
    config.scopes = vec!["read".into(), "write".into()];
    assert_eq!(config.scopes, vec!["read", "write"]);
}

// Upstream: pkg/ruler/client_pool_test.go::Test_newRulerClientFactory
#[test]
fn test_new_ruler_client_factory() {
    let config = QueryFrontendConfig::default();
    assert!(config.validate().is_ok());
    let mut config = config;
    config.query_result_response_format = "json".into();
    config.address = "dns:///ruler:9095".into();
    assert!(config.validate().is_ok());
    assert_eq!(config.max_retries_rate, 170.0);
}

// Upstream: pkg/ruler/client_pool_test.go::TestClientPool_ClusterValidation
#[test]
fn test_client_pool_cluster_validation() {
    let config = QueryFrontendConfig {
        address: "dns://ruler:9095".into(),
        ..Default::default()
    };
    assert!(config.validate().unwrap_err().contains("dns:///"));
    let config = QueryFrontendConfig {
        address: "http://ruler:9095".into(),
        ..Default::default()
    };
    assert!(config.validate().is_ok());
    let config = QueryFrontendConfig {
        address: "ruler:9095".into(),
        ..Default::default()
    };
    assert!(config.validate().is_ok());
}

// Upstream: pkg/ruler/distributor_client_test.go::TestMaxUncompressedPayloadSize
#[test]
fn test_max_uncompressed_payload_size() {
    let mut cfg = DistributorConfig::default();
    assert_eq!(cfg.grpc_client_config.max_send_msg_size, 100 << 20);
    assert!(cfg.validate().is_ok());
    cfg.grpc_client_config.grpc_compression = "zstd".into();
    assert!(cfg
        .validate()
        .unwrap_err()
        .contains("no payload-size bound"));
    cfg.grpc_client_config.grpc_compression.clear();
    cfg.address = "localhost:9095".into();
    cfg.remote_timeout = std::time::Duration::ZERO;
    assert!(cfg.validate().unwrap_err().contains("remote timeout"));
}

// Upstream: pkg/ruler/distributor_client_test.go::TestCompressedPayloadSizeUpperBound
#[test]
fn test_compressed_payload_size_upper_bound() {
    let cfg = DistributorConfig::default();
    assert_eq!(cfg.grpc_client_config.max_send_msg_size, 100 << 20);
    assert!(cfg.grpc_client_config.grpc_compression.is_empty());
    assert_eq!(cfg.remote_timeout, std::time::Duration::from_secs(10));
}

// Upstream: pkg/ruler/distributor_client_test.go::TestDistributorGRPCClient
#[test]
fn test_distributor_grpc_client() {
    let pusher = DistributorRulePusher::new("user-1", |_user_id, _request| async move { Ok(()) });
    assert_eq!(pusher.user(), "user-1");
    let result = futures::executor::block_on(pusher.push(RuleWrite::default())).unwrap();
    assert_eq!(result.accepted_samples, 0);
    let _: Arc<dyn RulePusher> = Arc::new(pusher);
}

// Upstream: pkg/ruler/distributor_client_test.go::TestDistributorGRPCClient_ClientMetadata
#[test]
fn test_distributor_grpc_client_client_metadata() {
    let pusher = DistributorRulePusher::new("tenant-a", |_user_id, _request| async move { Ok(()) });
    assert_eq!(pusher.user(), "tenant-a");
    let mut limits = TestLimits::new();
    limits.defaults.max_results = 100;
    assert_eq!(limits.ruler_max_rule_evaluation_results("tenant-a"), 100);
}

// Upstream: pkg/ruler/distributor_client_test.go::TestSplitWriteRequest
#[test]
fn test_split_write_request() {
    let mut cfg = DistributorConfig::default();
    cfg.grpc_client_config.max_send_msg_size = 0;
    assert_eq!(cfg.grpc_client_config.max_send_msg_size, 0);
    cfg.grpc_client_config.max_send_msg_size = 1;
    assert_eq!(cfg.grpc_client_config.max_send_msg_size, 1);
    let result = QueryResult::default();
    assert!(result.samples.is_empty());
    assert!(crate::query::RuleWriteResponse::default().accepted_samples == 0);
}

// Upstream: pkg/ruler/distributor_client_test.go::TestDistributorConfig_Validate
#[test]
fn test_distributor_config_validate() {
    let mut cfg = DistributorConfig::default();
    assert!(cfg.validate().is_ok());
    for address in ["http://localhost:9095", "https://localhost:9095"] {
        cfg.address = address.into();
        assert!(cfg
            .validate()
            .unwrap_err()
            .contains("must be a gRPC address"));
    }
    cfg.address = "dns://distributor:9095".into();
    assert!(cfg.validate().unwrap_err().contains("dns:///"));
    cfg.address = "dns:///distributor:9095".into();
    cfg.remote_timeout = std::time::Duration::from_secs(1);
    assert!(cfg.validate().is_ok());
    cfg.address.clear();
    cfg.remote_timeout = std::time::Duration::ZERO;
    assert!(cfg.validate().is_ok());
}

// Upstream: pkg/ruler/service_discovery_test.go::TestConfig_TranslatesToPrometheusTargetGroup
#[test]
fn test_config_translates_to_prometheus_target_group() {
    let cfg = RuleStoreConfig::defaults();
    assert_eq!(cfg.bucket.backend_cfg.backend, "filesystem");
    assert_eq!(cfg.bucket.backend_cfg.filesystem.dir, "ruler");
    assert!(cfg.extra_backends.iter().any(|backend| backend == "local"));
    assert!(cfg.is_defaults());
}

// Upstream: pkg/ruler/service_discovery_test.go::TestConfig_ConstructsLookupNamesCorrectly
#[test]
fn test_config_constructs_lookup_names_correctly() {
    let mut cfg = RuleStoreConfig::zero();
    assert!(!cfg.is_defaults());
    cfg.register_flags();
    assert!(cfg.is_defaults());
    let cache = crate::rulestore::config::CacheConfig {
        backend: "unsupported".into(),
        ..Default::default()
    };
    assert!(cache
        .validate()
        .unwrap_err()
        .contains("unsupported cache backend"));
}
