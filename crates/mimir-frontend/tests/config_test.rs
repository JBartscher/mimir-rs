#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/config_test.go.

use std::time::Duration;

use mimir_frontend::config::{CombinedFrontendConfig, MIMIR_ENGINE, PROMETHEUS_ENGINE};
use mimir_frontend::querymiddleware::Config as QueryMiddlewareConfig;

fn config_with_flag_defaults() -> CombinedFrontendConfig {
    CombinedFrontendConfig {
        query_middleware: QueryMiddlewareConfig::with_defaults(),
        ..CombinedFrontendConfig::default()
    }
}

fn check_validation(name: &str, config: &CombinedFrontendConfig, expected_error: Option<&str>) {
    match (config.validate(), expected_error) {
        (Ok(()), None) => {}
        (Err(actual), Some(expected)) => assert_eq!(actual, expected, "case {name:?}"),
        (Ok(()), Some(expected)) => {
            panic!("case {name:?}: expected validation error {expected:?}, got success")
        }
        (Err(actual), None) => {
            panic!("case {name:?}: expected validation success, got error {actual:?}")
        }
    }
}

// Upstream: pkg/frontend/config_test.go::TestConfig_Validate
#[test]
fn test_config_validate() {
    struct Case {
        name: &'static str,
        enable_remote_execution: bool,
        query_engine: &'static str,
        expected_error: Option<&'static str>,
    }

    let cases = [
        Case {
            name: "remote execution disabled, MQE enabled",
            enable_remote_execution: false,
            query_engine: MIMIR_ENGINE,
            expected_error: None,
        },
        Case {
            name: "remote execution disabled, MQE disabled",
            enable_remote_execution: false,
            query_engine: PROMETHEUS_ENGINE,
            expected_error: None,
        },
        Case {
            name: "remote execution enabled, MQE enabled",
            enable_remote_execution: true,
            query_engine: MIMIR_ENGINE,
            expected_error: None,
        },
        Case {
            name: "remote execution enabled, MQE disabled",
            enable_remote_execution: true,
            query_engine: PROMETHEUS_ENGINE,
            expected_error: Some(
                "remote execution is only supported when the Mimir query engine is in use (-query-frontend.query-engine=mimir)",
            ),
        },
    ];

    for case in cases {
        let mut config = config_with_flag_defaults();
        config.query_middleware.enable_remote_execution = case.enable_remote_execution;
        config.query_middleware.sharded_queries = false;
        config.query_middleware.split_queries_by_interval = Duration::ZERO;
        config
            .query_middleware
            .use_mqe_for_splitting_and_caching_results = case.enable_remote_execution;
        config.query_engine = case.query_engine.to_string();

        check_validation(case.name, &config, case.expected_error);
    }
}

// Upstream: pkg/frontend/config_test.go::TestConfig_Validate_QueueReservation
#[test]
fn test_config_validate_queue_reservation() {
    struct Case {
        name: &'static str,
        enable_remote_execution: bool,
        use_mqe_for_splitting: bool,
        sharded_queries: bool,
        use_mqe_for_sharding: bool,
        expected_error: Option<&'static str>,
    }

    let cases = [
        Case {
            name: "remote execution, MQE splitting and MQE sharding enabled",
            enable_remote_execution: true,
            use_mqe_for_splitting: true,
            sharded_queries: true,
            use_mqe_for_sharding: true,
            expected_error: None,
        },
        Case {
            name: "sharding disabled",
            enable_remote_execution: true,
            use_mqe_for_splitting: true,
            sharded_queries: false,
            use_mqe_for_sharding: false,
            expected_error: None,
        },
        Case {
            name: "remote execution disabled",
            enable_remote_execution: false,
            use_mqe_for_splitting: false,
            sharded_queries: false,
            use_mqe_for_sharding: false,
            expected_error: Some(
                "queue reservation is only supported when remote execution is enabled (-query-frontend.enable-remote-execution=true)",
            ),
        },
        Case {
            name: "MQE splitting disabled",
            enable_remote_execution: true,
            use_mqe_for_splitting: false,
            sharded_queries: true,
            use_mqe_for_sharding: true,
            expected_error: Some(
                "queue reservation is only supported when splitting and caching results inside MQE is enabled (-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results=true)",
            ),
        },
        Case {
            name: "MQE sharding disabled with sharding enabled",
            enable_remote_execution: true,
            use_mqe_for_splitting: true,
            sharded_queries: true,
            use_mqe_for_sharding: false,
            expected_error: Some(
                "using MQE for splitting and caching results with sharding enabled (-query-frontend.parallelize-shardable-queries=true) is only supported if running sharding inside MQE is enabled (-query-frontend.use-mimir-query-engine-for-sharding=true)",
            ),
        },
        Case {
            name: "MQE splitting and MQE sharding disabled with sharding enabled",
            enable_remote_execution: true,
            use_mqe_for_splitting: false,
            sharded_queries: true,
            use_mqe_for_sharding: false,
            expected_error: Some(
                "queue reservation is only supported when splitting and caching results inside MQE is enabled (-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results=true)",
            ),
        },
    ];

    for case in cases {
        let mut config = config_with_flag_defaults();
        config.frontend_v2.queue_reservation_enabled = true;
        config.query_engine = MIMIR_ENGINE.to_string();
        config.query_middleware.enable_remote_execution = case.enable_remote_execution;
        config
            .query_middleware
            .use_mqe_for_splitting_and_caching_results = case.use_mqe_for_splitting;
        config.query_middleware.sharded_queries = case.sharded_queries;
        config.query_middleware.use_mqe_for_sharding = case.use_mqe_for_sharding;

        check_validation(case.name, &config, case.expected_error);
    }
}
