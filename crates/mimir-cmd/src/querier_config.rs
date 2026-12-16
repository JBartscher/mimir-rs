//! Querier-side client and worker configuration readers.
//!
//! Ported from github.com/grafana/dskit/grpcclient/grpcclient.go (Config.RegisterFlagsWithPrefix),
//! github.com/grafana/dskit/kv/client.go (Config.RegisterFlagsWithPrefix),
//! pkg/querier/worker/worker.go (Config.RegisterFlags) and pkg/querier/querier.go
//! (StoreGatewayClientConfig, PreferAvailabilityZones).

use std::time::Duration;

use anyhow::{anyhow, Result};
use mimir_config::ingester::{GRPCClientConfig, KVStoreConfig};
use mimir_config::{GoDuration, MimirConfig};
use mimir_querier::store_gateway_client::StoreGatewayClientConfig;
use mimir_querier::worker::Config as WorkerConfig;

use crate::targets::{extra_bool, extra_duration, extra_i64, extra_str};

fn path<'a>(section: &[&'a str], tail: &[&'a str]) -> Vec<&'a str> {
    [section, tail].concat()
}

fn go_duration(d: Duration) -> GoDuration {
    GoDuration::from_nanos(d.as_nanos().min(i64::MAX as u128) as i64)
}

fn extra_f64(cfg: &MimirConfig, yaml: &[&str], flag: &str, default: f64) -> f64 {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        return v.parse().unwrap_or(default);
    }
    let mut cur = yaml.first().and_then(|k| cfg.extra_sections.get(*k));
    for key in yaml.iter().skip(1) {
        cur = cur.and_then(|v| v.get(*key));
    }
    cur.and_then(serde_yaml::Value::as_f64).unwrap_or(default)
}

pub(crate) fn extra_csv(cfg: &MimirConfig, yaml: &[&str], flag: &str) -> Vec<String> {
    let split = |s: &str| -> Vec<String> {
        s.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect()
    };
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        return split(v);
    }
    let mut cur = yaml.first().and_then(|k| cfg.extra_sections.get(*k));
    for key in yaml.iter().skip(1) {
        cur = cur.and_then(|v| v.get(*key));
    }
    match cur {
        Some(serde_yaml::Value::String(s)) => split(s),
        Some(serde_yaml::Value::Sequence(items)) => items
            .iter()
            .filter_map(serde_yaml::Value::as_str)
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

/// dskit `grpcclient.Config` registered under `prefix` and stored inline at YAML `section`.
pub(crate) fn grpc_client(cfg: &MimirConfig, section: &[&str], prefix: &str) -> GRPCClientConfig {
    let d = GRPCClientConfig::default();
    let s = |key: &str, flag: &str, default: &str| {
        extra_str(
            cfg,
            &path(section, &[key]),
            &format!("{prefix}.{flag}"),
            default,
        )
    };
    let b = |key: &str, flag: &str, default: bool| {
        extra_bool(
            cfg,
            &path(section, &[key]),
            &format!("{prefix}.{flag}"),
            default,
        )
    };
    let i = |key: &str, flag: &str, default: i64| {
        extra_i64(
            cfg,
            &path(section, &[key]),
            &format!("{prefix}.{flag}"),
            default,
        )
    };
    let dur = |yaml: &[&str], flag: &str, default: GoDuration| {
        go_duration(extra_duration(
            cfg,
            &path(section, yaml),
            &format!("{prefix}.{flag}"),
            default.as_std().unwrap_or_default(),
        ))
    };
    let mut g = d.clone();
    g.max_recv_msg_size = i(
        "max_recv_msg_size",
        "grpc-max-recv-msg-size",
        d.max_recv_msg_size,
    );
    g.max_send_msg_size = i(
        "max_send_msg_size",
        "grpc-max-send-msg-size",
        d.max_send_msg_size,
    );
    g.grpc_compression = s("grpc_compression", "grpc-compression", &d.grpc_compression);
    g.rate_limit = extra_f64(
        cfg,
        &path(section, &["rate_limit"]),
        &format!("{prefix}.grpc-client-rate-limit"),
        d.rate_limit,
    );
    g.rate_limit_burst = i(
        "rate_limit_burst",
        "grpc-client-rate-limit-burst",
        d.rate_limit_burst,
    );
    g.backoff_on_ratelimits = b(
        "backoff_on_ratelimits",
        "backoff-on-ratelimits",
        d.backoff_on_ratelimits,
    );
    g.backoff_config.min_period = dur(
        &["backoff_config", "min_period"],
        "backoff-min-period",
        d.backoff_config.min_period,
    );
    g.backoff_config.max_period = dur(
        &["backoff_config", "max_period"],
        "backoff-max-period",
        d.backoff_config.max_period,
    );
    g.backoff_config.max_retries = extra_i64(
        cfg,
        &path(section, &["backoff_config", "max_retries"]),
        &format!("{prefix}.backoff-retries"),
        d.backoff_config.max_retries,
    );
    let bytes = |key: &str, flag: &str, default: u64| -> u64 {
        let raw = s(key, flag, "");
        if raw.is_empty() {
            return i(key, flag, default as i64).max(0) as u64;
        }
        mimir_config::HumanBytes::parse_str(&raw).unwrap_or(default)
    };
    g.initial_stream_window_size.0 = bytes(
        "initial_stream_window_size",
        "initial-stream-window-size",
        d.initial_stream_window_size.0,
    );
    g.initial_connection_window_size.0 = bytes(
        "initial_connection_window_size",
        "initial-connection-window-size",
        d.initial_connection_window_size.0,
    );
    g.tls_enabled = b("tls_enabled", "tls-enabled", d.tls_enabled);
    g.tls_cert_path = s("tls_cert_path", "tls-cert-path", "");
    g.tls_key_path = s("tls_key_path", "tls-key-path", "");
    g.tls_ca_path = s("tls_ca_path", "tls-ca-path", "");
    g.tls_server_name = s("tls_server_name", "tls-server-name", "");
    g.tls_insecure_skip_verify = b(
        "tls_insecure_skip_verify",
        "tls-insecure-skip-verify",
        false,
    );
    g.tls_cipher_suites = s("tls_cipher_suites", "tls-cipher-suites", "");
    g.tls_min_version = s("tls_min_version", "tls-min-version", "");
    g.connect_timeout = dur(&["connect_timeout"], "connect-timeout", d.connect_timeout);
    g.connect_backoff_base_delay = dur(
        &["connect_backoff_base_delay"],
        "connect-backoff-base-delay",
        d.connect_backoff_base_delay,
    );
    g.connect_backoff_max_delay = dur(
        &["connect_backoff_max_delay"],
        "connect-backoff-max-delay",
        d.connect_backoff_max_delay,
    );
    g.keepalive_time = dur(&["keepalive_time"], "keepalive-time", d.keepalive_time);
    g.keepalive_timeout = dur(
        &["keepalive_timeout"],
        "keepalive-timeout",
        d.keepalive_timeout,
    );
    g.cluster_validation.label = extra_str(
        cfg,
        &path(section, &["cluster_validation", "label"]),
        &format!("{prefix}.cluster-validation.label"),
        "",
    );
    g
}

/// Converts to the querier-side client config.
pub(crate) fn proto_grpc_client(
    g: &GRPCClientConfig,
    _prefix: &str,
) -> Result<mimir_proto::grpcclient::Config> {
    let d = mimir_proto::grpcclient::Config::default();
    Ok(mimir_proto::grpcclient::Config {
        max_recv_msg_size: g.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: g.max_send_msg_size.max(0) as usize,
        grpc_compression: g.grpc_compression.clone(),
        rate_limit: g.rate_limit,
        rate_limit_burst: g.rate_limit_burst.max(0) as usize,
        backoff_on_ratelimits: g.backoff_on_ratelimits,
        backoff_min_period: g
            .backoff_config
            .min_period
            .as_std()
            .unwrap_or(d.backoff_min_period),
        backoff_max_period: g
            .backoff_config
            .max_period
            .as_std()
            .unwrap_or(d.backoff_max_period),
        backoff_max_retries: g.backoff_config.max_retries.max(0) as usize,
        initial_stream_window_size: g.initial_stream_window_size.0,
        initial_connection_window_size: g.initial_connection_window_size.0,
        tls_enabled: g.tls_enabled,
        tls_cert_path: g.tls_cert_path.clone(),
        tls_key_path: g.tls_key_path.clone(),
        tls_ca_path: g.tls_ca_path.clone(),
        tls_server_name: g.tls_server_name.clone(),
        tls_insecure_skip_verify: g.tls_insecure_skip_verify,
        tls_cipher_suites: g.tls_cipher_suites.clone(),
        tls_min_version: g.tls_min_version.clone(),
        connect_timeout: g.connect_timeout.as_std().unwrap_or(d.connect_timeout),
        connect_backoff_base_delay: g
            .connect_backoff_base_delay
            .as_std()
            .unwrap_or(d.connect_backoff_base_delay),
        connect_backoff_max_delay: g
            .connect_backoff_max_delay
            .as_std()
            .unwrap_or(d.connect_backoff_max_delay),
        keepalive_time: g.keepalive_time.as_std().unwrap_or(d.keepalive_time),
        keepalive_timeout: g.keepalive_timeout.as_std().unwrap_or(d.keepalive_timeout),
        cluster_validation_label: g.cluster_validation.label.clone(),
        ..d
    })
}

/// dskit `kv.Config` registered under `flag_prefix` (e.g. `query-scheduler.ring.`) at YAML `section`.
pub(crate) fn kvstore(
    cfg: &MimirConfig,
    section: &[&str],
    flag_prefix: &str,
    default_prefix: &str,
) -> KVStoreConfig {
    let mut kv = KVStoreConfig::default();
    let s = |yaml: &[&str], flag: &str, default: &str| {
        extra_str(
            cfg,
            &path(section, yaml),
            &format!("{flag_prefix}{flag}"),
            default,
        )
    };
    let b = |yaml: &[&str], flag: &str, default: bool| {
        extra_bool(
            cfg,
            &path(section, yaml),
            &format!("{flag_prefix}{flag}"),
            default,
        )
    };
    let dur = |yaml: &[&str], flag: &str, default: GoDuration| {
        go_duration(extra_duration(
            cfg,
            &path(section, yaml),
            &format!("{flag_prefix}{flag}"),
            default.as_std().unwrap_or_default(),
        ))
    };
    kv.store = s(&["store"], "store", "memberlist");
    kv.prefix = s(&["prefix"], "prefix", default_prefix);
    let c = kv.consul.clone();
    kv.consul.host = s(&["consul", "host"], "consul.hostname", &c.host);
    kv.consul.acl_token = s(&["consul", "acl_token"], "consul.acl-token", &c.acl_token);
    kv.consul.http_client_timeout = dur(
        &["consul", "http_client_timeout"],
        "consul.client-timeout",
        c.http_client_timeout,
    );
    kv.consul.consistent_reads = b(
        &["consul", "consistent_reads"],
        "consul.consistent-reads",
        c.consistent_reads,
    );
    kv.consul.watch_rate_limit = extra_f64(
        cfg,
        &path(section, &["consul", "watch_rate_limit"]),
        &format!("{flag_prefix}consul.watch-rate-limit"),
        c.watch_rate_limit,
    );
    kv.consul.watch_burst_size = extra_i64(
        cfg,
        &path(section, &["consul", "watch_burst_size"]),
        &format!("{flag_prefix}consul.watch-burst-size"),
        c.watch_burst_size,
    );
    kv.consul.cas_retry_delay = dur(
        &["consul", "cas_retry_delay"],
        "consul.cas-retry-delay",
        c.cas_retry_delay,
    );
    let e = kv.etcd.clone();
    kv.etcd.endpoints = extra_csv(
        cfg,
        &path(section, &["etcd", "endpoints"]),
        &format!("{flag_prefix}etcd.endpoints"),
    );
    kv.etcd.dial_timeout = dur(
        &["etcd", "dial_timeout"],
        "etcd.dial-timeout",
        e.dial_timeout,
    );
    kv.etcd.max_retries = extra_i64(
        cfg,
        &path(section, &["etcd", "max_retries"]),
        &format!("{flag_prefix}etcd.max-retries"),
        e.max_retries,
    );
    kv.etcd.tls_enabled = b(&["etcd", "tls_enabled"], "etcd.tls-enabled", false);
    kv.etcd.tls_cert_path = s(&["etcd", "tls_cert_path"], "etcd.tls-cert-path", "");
    kv.etcd.tls_key_path = s(&["etcd", "tls_key_path"], "etcd.tls-key-path", "");
    kv.etcd.tls_ca_path = s(&["etcd", "tls_ca_path"], "etcd.tls-ca-path", "");
    kv.etcd.tls_server_name = s(&["etcd", "tls_server_name"], "etcd.tls-server-name", "");
    kv.etcd.tls_insecure_skip_verify = b(
        &["etcd", "tls_insecure_skip_verify"],
        "etcd.tls-insecure-skip-verify",
        false,
    );
    kv.etcd.tls_cipher_suites = s(&["etcd", "tls_cipher_suites"], "etcd.tls-cipher-suites", "");
    kv.etcd.tls_min_version = s(&["etcd", "tls_min_version"], "etcd.tls-min-version", "");
    kv.etcd.username = s(&["etcd", "username"], "etcd.username", "");
    kv.etcd.password = s(&["etcd", "password"], "etcd.password", "");
    let m = kv.multi.clone();
    kv.multi.primary = s(&["multi", "primary"], "multi.primary", &m.primary);
    kv.multi.secondary = s(&["multi", "secondary"], "multi.secondary", &m.secondary);
    kv.multi.mirror_enabled = b(
        &["multi", "mirror_enabled"],
        "multi.mirror-enabled",
        m.mirror_enabled,
    );
    kv.multi.mirror_timeout = dur(
        &["multi", "mirror_timeout"],
        "multi.mirror-timeout",
        m.mirror_timeout,
    );
    kv
}

fn query_scheduler_discovery(cfg: &MimirConfig) -> mimir_scheduler::schedulerdiscovery::Config {
    let mut c = mimir_scheduler::schedulerdiscovery::Config::default();
    c.service_discovery_mode = extra_str(
        cfg,
        &["query_scheduler", "service_discovery_mode"],
        "query-scheduler.service-discovery-mode",
        mimir_scheduler::schedulerdiscovery::config::MODE_DNS,
    );
    c.max_used_instances = extra_i64(
        cfg,
        &["query_scheduler", "max_used_instances"],
        "query-scheduler.max-used-instances",
        0,
    );
    let r = &mut c.ring;
    r.kvstore = kvstore(
        cfg,
        &["query_scheduler", "ring", "kvstore"],
        "query-scheduler.ring.",
        "collectors/",
    );
    r.heartbeat_period = go_duration(extra_duration(
        cfg,
        &["query_scheduler", "ring", "heartbeat_period"],
        "query-scheduler.ring.heartbeat-period",
        Duration::from_secs(15),
    ));
    r.heartbeat_timeout = go_duration(extra_duration(
        cfg,
        &["query_scheduler", "ring", "heartbeat_timeout"],
        "query-scheduler.ring.heartbeat-timeout",
        Duration::from_secs(60),
    ));
    r.auto_forget_unhealthy_periods = extra_i64(
        cfg,
        &["query_scheduler", "ring", "auto_forget_unhealthy_periods"],
        "query-scheduler.ring.auto-forget-unhealthy-periods",
        10,
    );
    r.instance_id = extra_str(
        cfg,
        &["query_scheduler", "ring", "instance_id"],
        "query-scheduler.ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    let interfaces = extra_csv(
        cfg,
        &["query_scheduler", "ring", "instance_interface_names"],
        "query-scheduler.ring.instance-interface-names",
    );
    if !interfaces.is_empty() {
        r.instance_interface_names = interfaces;
    }
    r.instance_port = extra_i64(
        cfg,
        &["query_scheduler", "ring", "instance_port"],
        "query-scheduler.ring.instance-port",
        0,
    );
    r.instance_addr = extra_str(
        cfg,
        &["query_scheduler", "ring", "instance_addr"],
        "query-scheduler.ring.instance-addr",
        "",
    );
    r.instance_enable_ipv6 = extra_bool(
        cfg,
        &["query_scheduler", "ring", "instance_enable_ipv6"],
        "query-scheduler.ring.instance-enable-ipv6",
        false,
    );
    c
}

/// `worker.Config` from `frontend_worker` / `-querier.*`, with `MaxConcurrentRequests` and
/// `QuerySchedulerDiscovery` injected like `initQuerier` (pkg/mimir/modules.go).
pub(crate) fn worker_config(cfg: &MimirConfig) -> Result<WorkerConfig> {
    let mut w = WorkerConfig::default();
    w.scheduler_address = extra_str(
        cfg,
        &["frontend_worker", "scheduler_address"],
        "querier.scheduler-address",
        "",
    );
    w.dns_lookup_period = extra_duration(
        cfg,
        &["frontend_worker", "dns_lookup_duration"],
        "querier.dns-lookup-period",
        Duration::from_secs(10),
    );
    w.querier_id = extra_str(cfg, &["frontend_worker", "id"], "querier.id", "");
    let frontend = grpc_client(
        cfg,
        &["frontend_worker", "grpc_client_config"],
        "querier.frontend-client",
    );
    w.query_frontend_grpc_client_config.config =
        proto_grpc_client(&frontend, "querier.frontend-client")?;
    w.query_frontend_grpc_client_config
        .config
        .custom_compressors = vec!["s2".to_string()];
    w.query_frontend_grpc_client_config
        .health_check_grace_period = extra_duration(
        cfg,
        &[
            "frontend_worker",
            "grpc_client_config",
            "health_check_grace_period",
        ],
        "querier.frontend-client.health-check-grace-period",
        Duration::ZERO,
    );
    let scheduler = grpc_client(
        cfg,
        &["frontend_worker", "query_scheduler_grpc_client_config"],
        "querier.scheduler-client",
    );
    w.query_scheduler_grpc_client_config =
        proto_grpc_client(&scheduler, "querier.scheduler-client")?;
    w.query_scheduler_grpc_client_config.custom_compressors = vec!["s2".to_string()];
    w.max_concurrent_requests = extra_i64(
        cfg,
        &["querier", "max_concurrent"],
        "querier.max-concurrent",
        8,
    )
    .max(0) as usize;
    w.query_scheduler_discovery = query_scheduler_discovery(cfg);
    w.query_scheduler_discovery
        .validate()
        .map_err(|e| anyhow!("invalid query-scheduler service discovery config: {e}"))?;
    w.validate()
        .map_err(|e| anyhow!("invalid frontend worker config: {e}"))?;
    Ok(w)
}

pub(crate) fn store_gateway_client_config(cfg: &MimirConfig) -> Result<StoreGatewayClientConfig> {
    let g = grpc_client(
        cfg,
        &["querier", "store_gateway_client"],
        "querier.store-gateway-client",
    );
    Ok(StoreGatewayClientConfig {
        grpc: proto_grpc_client(&g, "querier.store-gateway-client")?,
        health_check_grace_period: extra_duration(
            cfg,
            &[
                "querier",
                "store_gateway_client",
                "health_check_grace_period",
            ],
            "querier.store-gateway-client.health-check-grace-period",
            Duration::ZERO,
        ),
    })
}

pub(crate) fn dynamic_replication_config(
    cfg: &MimirConfig,
) -> mimir_storegateway::dynamic_replication::DynamicReplicationConfig {
    let d = mimir_storegateway::dynamic_replication::DynamicReplicationConfig::default();
    mimir_storegateway::dynamic_replication::DynamicReplicationConfig {
        enabled: extra_bool(
            cfg,
            &["store_gateway", "dynamic_replication", "enabled"],
            "store-gateway.dynamic-replication.enabled",
            d.enabled,
        ),
        max_time_threshold: extra_duration(
            cfg,
            &["store_gateway", "dynamic_replication", "max_time_threshold"],
            "store-gateway.dynamic-replication.max-time-threshold",
            d.max_time_threshold,
        ),
        multiple: extra_i64(
            cfg,
            &["store_gateway", "dynamic_replication", "multiple"],
            "store-gateway.dynamic-replication.multiple",
            d.multiple,
        ),
    }
}
