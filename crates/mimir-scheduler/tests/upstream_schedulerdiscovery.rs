#![allow(clippy::unwrap_used)]
#![allow(non_snake_case, dead_code, unused_imports, clippy::type_complexity)]

//! Upstream scheduler discovery tests.

use mimir_config::duration::GoDuration;
use mimir_scheduler::schedulerdiscovery::config::{Config, ModeDNS, ModeRing};
use mimir_scheduler::schedulerdiscovery::ring::RingConfig;

fn default_config() -> Config {
    Config::default()
}

// Upstream: pkg/scheduler/schedulerdiscovery/config_test.go::TestConfig_Validate
#[test]
fn TestConfig_Validate() {
    let cases: Vec<(&str, Box<dyn Fn(&mut Config)>, Option<&str>)> = vec![
        ("should pass with default config", Box::new(|_| {}), None),
        (
            "should fail if service discovery mode is invalid",
            Box::new(|cfg| cfg.service_discovery_mode = "xxx".to_string()),
            Some("unsupported query-scheduler service discovery mode"),
        ),
        (
            "should fail if service discovery mode is set to DNS and max used instances has been configured",
            Box::new(|cfg| {
                cfg.service_discovery_mode = ModeDNS.to_string();
                cfg.max_used_instances = 1;
            }),
            Some("the query-scheduler max used instances can be set only when -query-scheduler.service-discovery-mode is set to 'ring'"),
        ),
        (
            "should pass if service discovery mode is set to ring and max used instances has been configured",
            Box::new(|cfg| {
                cfg.service_discovery_mode = ModeRing.to_string();
                cfg.max_used_instances = 1;
            }),
            None,
        ),
        (
            "should fail if service discovery mode is set to ring but max used instances is negative",
            Box::new(|cfg| {
                cfg.service_discovery_mode = ModeRing.to_string();
                cfg.max_used_instances = -1;
            }),
            Some("the query-scheduler max used instances can't be negative"),
        ),
    ];
    for (_, setup, expected) in cases {
        let mut cfg = default_config();
        setup(&mut cfg);
        match expected {
            None => assert!(cfg.validate().is_ok(), "{:?}", cfg.validate()),
            Some(expected) => {
                let err = cfg.validate().unwrap_err();
                assert!(err.contains(expected), "{err}");
            }
        }
    }
}

fn ring_config() -> RingConfig {
    RingConfig::default()
}

// Upstream: pkg/scheduler/schedulerdiscovery/ring_test.go::TestRingConfig_DefaultConfigToBasicLifecyclerConfig
#[test]
fn TestRingConfig_DefaultConfigToBasicLifecyclerConfig() {
    let mut cfg = ring_config();
    cfg.instance_addr = "127.0.0.1".to_string();
    cfg.instance_port = 9095;
    let actual = cfg.to_basic_lifecycler_config(0).unwrap();
    assert_eq!(cfg.instance_id, actual.id);
    assert_eq!("127.0.0.1:9095", actual.addr);
    assert_eq!(
        cfg.heartbeat_period.as_std().unwrap(),
        actual.heartbeat_period
    );
    assert_eq!(
        cfg.heartbeat_timeout.as_std().unwrap(),
        actual.heartbeat_timeout
    );
    assert_eq!(Duration::ZERO, actual.tokens_observe_period);
    assert_eq!(1, actual.num_tokens);
    assert!(!actual.keep_instance_in_the_ring_on_shutdown);
}

// Upstream: pkg/scheduler/schedulerdiscovery/ring_test.go::TestRingConfig_CustomConfigToBasicLifecyclerConfig
#[test]
fn TestRingConfig_CustomConfigToBasicLifecyclerConfig() {
    let mut cfg = ring_config();
    cfg.heartbeat_period = GoDuration::from_secs(1);
    cfg.heartbeat_timeout = GoDuration::from_secs(10);
    cfg.instance_id = "test".to_string();
    cfg.instance_port = 10;
    cfg.instance_addr = "1.2.3.4".to_string();
    let actual = cfg.to_basic_lifecycler_config(10).unwrap();
    assert_eq!("test", actual.id);
    assert_eq!("1.2.3.4:10", actual.addr);
    assert_eq!(Duration::from_secs(1), actual.heartbeat_period);
    assert_eq!(Duration::from_secs(10), actual.heartbeat_timeout);
    assert_eq!(Duration::ZERO, actual.tokens_observe_period);
    assert_eq!(1, actual.num_tokens);
    assert!(!actual.keep_instance_in_the_ring_on_shutdown);
}

// Upstream: pkg/scheduler/schedulerdiscovery/ring_test.go::TestRingConfig_AddressFamilies
#[test]
fn TestRingConfig_AddressFamilies() {
    let mut cfg = ring_config();
    cfg.instance_addr = "1.2.3.4".to_string();
    cfg.instance_port = 10;
    assert_eq!(
        "1.2.3.4:10",
        cfg.to_basic_lifecycler_config(0).unwrap().addr
    );

    let mut cfg = ring_config();
    cfg.instance_addr = "::1".to_string();
    cfg.instance_port = 10;
    assert_eq!("[::1]:10", cfg.to_basic_lifecycler_config(0).unwrap().addr);
}

use std::time::Duration;
