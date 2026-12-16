//! query-scheduler module (pkg/mimir/modules.go initQueryScheduler,
//! pkg/api/api.go RegisterQueryScheduler).

#![allow(dead_code)]
#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use axum::extract::{RawQuery, Request};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::Service;
use mimir_config::{GoDuration, MimirConfig};
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_scheduler::schedulerdiscovery::config::{Config as DiscoveryConfig, MODE_DNS};
use mimir_scheduler::schedulerdiscovery::ring::RingConfig;
use mimir_scheduler::{Config, Limits, Scheduler};
use prometheus::Registry;

use crate::grpc::GrpcCompressionEchoService;
use crate::modules::ModuleStates;
use crate::targets::{
    extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener, start_service,
    stop_service,
};

pub(crate) const MODULE_NAME: &str = "query-scheduler";

pub(crate) struct QuerySchedulerModule {
    pub scheduler: Arc<Scheduler>,
    pub service: Arc<dyn Service>,
    pub grpc_max_recv_msg_size: usize,
    pub grpc_max_send_msg_size: usize,
}

struct SchedulerLimits {
    overrides: mimir_config::Overrides,
}

impl Limits for SchedulerLimits {
    fn max_queriers_per_user(&self, user: &str) -> i64 {
        self.overrides.max_queriers_per_user(user)
    }
}

fn duration_field(cfg: &MimirConfig, path: &[&str], flag: &str, default: Duration) -> GoDuration {
    GoDuration::from_nanos(extra_duration(cfg, path, flag, default).as_nanos() as i64)
}

fn ring_config(cfg: &MimirConfig) -> Result<RingConfig> {
    let mut c = RingConfig::default();
    c.kvstore =
        crate::targets_storegateway::kv_store_config_csv(cfg, "query_scheduler", &["ring"])?;
    c.instance_interface_names = crate::targets_storegateway::effective_string_list(
        cfg,
        &["query_scheduler", "ring", "instance_interface_names"],
    )
    .map_err(|e| anyhow!("query-scheduler init: {e}"))?;
    c.heartbeat_period = duration_field(
        cfg,
        &["query_scheduler", "ring", "heartbeat_period"],
        "query-scheduler.ring.heartbeat-period",
        Duration::from_secs(15),
    );
    c.heartbeat_timeout = duration_field(
        cfg,
        &["query_scheduler", "ring", "heartbeat_timeout"],
        "query-scheduler.ring.heartbeat-timeout",
        Duration::from_secs(60),
    );
    c.auto_forget_unhealthy_periods = extra_i64(
        cfg,
        &["query_scheduler", "ring", "auto_forget_unhealthy_periods"],
        "query-scheduler.ring.auto-forget-unhealthy-periods",
        10,
    );
    c.instance_id = extra_str(
        cfg,
        &["query_scheduler", "ring", "instance_id"],
        "query-scheduler.ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    c.instance_port = extra_i64(
        cfg,
        &["query_scheduler", "ring", "instance_port"],
        "query-scheduler.ring.instance-port",
        0,
    );
    c.instance_addr = extra_str(
        cfg,
        &["query_scheduler", "ring", "instance_addr"],
        "query-scheduler.ring.instance-addr",
        "",
    );
    c.instance_enable_ipv6 = extra_bool(
        cfg,
        &["query_scheduler", "ring", "instance_enable_ipv6"],
        "query-scheduler.ring.instance-enable-ipv6",
        false,
    );
    Ok(c)
}

fn discovery_config(cfg: &MimirConfig) -> Result<DiscoveryConfig> {
    let mut c = DiscoveryConfig::default();
    c.service_discovery_mode = extra_str(
        cfg,
        &["query_scheduler", "service_discovery_mode"],
        "query-scheduler.service-discovery-mode",
        MODE_DNS,
    );
    c.max_used_instances = extra_i64(
        cfg,
        &["query_scheduler", "max_used_instances"],
        "query-scheduler.max-used-instances",
        0,
    );
    c.ring = ring_config(cfg)?;
    Ok(c)
}

fn grpc_client_config(cfg: &MimirConfig) -> mimir_scheduler::scheduler::GrpcClientConfig {
    let g = crate::targets_querier::querier_config::grpc_client(
        cfg,
        &["query_scheduler", "grpc_client_config"],
        "query-scheduler.grpc-client-config",
    );
    let d = mimir_scheduler::scheduler::GrpcClientConfig::default();
    mimir_scheduler::scheduler::GrpcClientConfig {
        max_recv_msg_size: g.max_recv_msg_size,
        max_send_msg_size: g.max_send_msg_size,
        grpc_compression: g.grpc_compression,
        initial_stream_window_size: g.initial_stream_window_size.0.min(u32::MAX as u64) as u32,
        initial_connection_window_size: g.initial_connection_window_size.0.min(u32::MAX as u64)
            as u32,
        tls_enabled: g.tls_enabled,
        tls_cert_path: g.tls_cert_path,
        tls_key_path: g.tls_key_path,
        tls_ca_path: g.tls_ca_path,
        tls_server_name: g.tls_server_name,
        tls_insecure_skip_verify: g.tls_insecure_skip_verify,
        tls_cipher_suites: g.tls_cipher_suites,
        tls_min_version: g.tls_min_version,
        connect_timeout: g.connect_timeout.as_std().unwrap_or(d.connect_timeout),
        keepalive_time: g.keepalive_time.as_std().unwrap_or(d.keepalive_time),
        keepalive_timeout: g.keepalive_timeout.as_std().unwrap_or(d.keepalive_timeout),
        cluster_validation_label: g.cluster_validation.label,
    }
}

pub(crate) fn scheduler_config(cfg: &MimirConfig) -> Result<Config> {
    let mut c = Config::default();
    c.max_outstanding_per_tenant = extra_i64(
        cfg,
        &["query_scheduler", "max_outstanding_requests_per_tenant"],
        "query-scheduler.max-outstanding-requests-per-tenant",
        100,
    ) as usize;
    c.querier_forget_delay = extra_duration(
        cfg,
        &["query_scheduler", "querier_forget_delay"],
        "query-scheduler.querier-forget-delay",
        Duration::ZERO,
    );
    c.queue_max_wait_metric_enabled = extra_bool(
        cfg,
        &["query_scheduler", "queue_max_wait_metric_enabled"],
        "query-scheduler.queue-max-wait-metric-enabled",
        true,
    );
    c.max_queue_length_metric_enabled = extra_bool(
        cfg,
        &["query_scheduler", "max_queue_length_metric_enabled"],
        "query-scheduler.max-queue-length-metric-enabled",
        false,
    );
    c.queue_reservation_enabled = extra_bool(
        cfg,
        &["query_scheduler", "queue_reservation_enabled"],
        "query-scheduler.queue-reservation-enabled",
        false,
    );
    c.queue_reservation_timeout = extra_duration(
        cfg,
        &["query_scheduler", "queue_reservation_timeout"],
        "query-scheduler.queue-reservation-timeout",
        Duration::from_secs(5),
    );
    c.grpc_client_config = grpc_client_config(cfg);
    c.discovery = discovery_config(cfg)?;
    Ok(c)
}

pub(crate) fn init(
    cfg: &MimirConfig,
    overrides: mimir_config::Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    grpc_listen_port: i64,
    logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<QuerySchedulerModule> {
    let mut scfg = scheduler_config(cfg)?;
    // Go: initQueryScheduler sets SchedulerRing.ListenPort = cfg.Server.GRPCListenPort.
    scfg.discovery.ring.listen_port = grpc_listen_port;
    scfg.validate()
        .map_err(|e| anyhow!("query-scheduler init: {e}"))?;
    let limits = Arc::new(SchedulerLimits { overrides });
    let scheduler = Scheduler::new_with_memberlist(
        scfg,
        limits,
        logger,
        Some(registry),
        memberlist,
        grpc_listen_port,
    )
    .map_err(|e| anyhow!("query-scheduler init: {e}"))?;
    let service: Arc<dyn Service> = scheduler.clone();
    Ok(QuerySchedulerModule {
        scheduler,
        service,
        grpc_max_recv_msg_size: cfg.server.grpc_server_max_recv_msg_size.max(0) as usize,
        grpc_max_send_msg_size: cfg.server.grpc_server_max_send_msg_size.max(0) as usize,
    })
}

pub(crate) async fn start(
    module: &QuerySchedulerModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    modules.add(MODULE_NAME, {
        let scheduler = Arc::clone(&module.scheduler);
        Arc::new(move || scheduler.state()) as crate::modules::StateFn
    });
    start_service(logger, MODULE_NAME, &module.service).await?;
    module_failure_listener(&module.service, MODULE_NAME.to_string(), module_failed_tx);
    Ok(())
}

pub(crate) async fn stop(module: &QuerySchedulerModule, logger: &dyn Logger) {
    stop_service(logger, MODULE_NAME, &module.service).await;
}

pub(crate) fn router(module: &QuerySchedulerModule) -> Router {
    let get_scheduler = Arc::clone(&module.scheduler);
    let post_scheduler = Arc::clone(&module.scheduler);
    Router::new().route(
        "/query-scheduler/ring",
        get(move |headers: HeaderMap, raw: RawQuery| {
            let scheduler = Arc::clone(&get_scheduler);
            async move {
                mimir_scheduler::http::ring_handler_async(
                    scheduler.as_ref(),
                    &headers,
                    raw.0.as_deref(),
                )
                .await
            }
        })
        .post(move |req: Request| {
            let scheduler = Arc::clone(&post_scheduler);
            async move { mimir_scheduler::http::ring_handler_post(scheduler.as_ref(), req).await }
        }),
    )
}

pub(crate) fn add_grpc_services(
    module: &QuerySchedulerModule,
    routes: tonic::service::Routes,
) -> tonic::service::Routes {
    let (frontend, querier) = grpc_services(
        &module.scheduler,
        module.grpc_max_recv_msg_size,
        module.grpc_max_send_msg_size,
    );
    routes.add_service(frontend).add_service(querier)
}

type FrontendServer =
    mimir_proto::schedulerpb::scheduler_for_frontend_server::SchedulerForFrontendServer<Scheduler>;
type QuerierServer =
    mimir_proto::schedulerpb::scheduler_for_querier_server::SchedulerForQuerierServer<Scheduler>;

fn grpc_services(
    scheduler: &Arc<Scheduler>,
    max_recv: usize,
    max_send: usize,
) -> (
    GrpcCompressionEchoService<FrontendServer>,
    GrpcCompressionEchoService<QuerierServer>,
) {
    let frontend = FrontendServer::from_arc(Arc::clone(scheduler))
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX);
    let querier = QuerierServer::from_arc(Arc::clone(scheduler))
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX);
    (
        GrpcCompressionEchoService::new_with_limits(frontend, max_recv, max_send)
            .with_client_streaming_methods(&["/schedulerpb.SchedulerForFrontend/FrontendLoop"]),
        GrpcCompressionEchoService::new_with_limits(querier, max_recv, max_send)
            .with_client_streaming_methods(&["/schedulerpb.SchedulerForQuerier/QuerierLoop"]),
    )
}

pub(crate) fn index_links(_module: &QuerySchedulerModule) -> Vec<crate::http::IndexPageLink> {
    vec![crate::http::IndexPageLink {
        desc: "Ring status".to_string(),
        path: "query-scheduler/ring".to_string(),
        dangerous: false,
    }]
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use prost::Message;
    use std::io::Write;
    use tower::ServiceExt;

    struct TestLogger;

    impl Logger for TestLogger {
        fn log(&self, _level: mimir_common::logging::LogLevel, _kvs: &[(&str, &str)]) {}
    }

    fn test_scheduler() -> Arc<Scheduler> {
        let cfg = MimirConfig::default();
        let module = init(
            &cfg,
            mimir_config::Overrides::new(cfg.limits.clone()),
            None,
            9095,
            Arc::new(TestLogger),
            &Registry::new(),
        )
        .unwrap();
        assert_eq!(module.grpc_max_recv_msg_size, 100 << 20);
        assert_eq!(module.grpc_max_send_msg_size, 100 << 20);
        module.scheduler
    }

    fn frame(payload: &[u8], compressed: bool) -> Bytes {
        let mut out = Vec::with_capacity(payload.len() + 5);
        out.push(u8::from(compressed));
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(payload);
        Bytes::from(out)
    }

    async fn notify_shutdown(
        scheduler: &Arc<Scheduler>,
        encoding: Option<&str>,
        body: Bytes,
        max_recv: usize,
    ) -> String {
        let (_, querier) = grpc_services(scheduler, max_recv, 100 << 20);
        let mut req = http::Request::builder()
            .method("POST")
            .uri("/schedulerpb.SchedulerForQuerier/NotifyQuerierShutdown")
            .header("content-type", "application/grpc")
            .header("te", "trailers");
        if let Some(enc) = encoding {
            req = req.header("grpc-encoding", enc);
        }
        let req = req
            .body(tonic::body::BoxBody::new(
                Full::new(body).map_err(|e| match e {}),
            ))
            .unwrap();
        let resp = querier.oneshot(req).await.unwrap();
        if let Some(status) = resp.headers().get("grpc-status") {
            return status.to_str().unwrap().to_string();
        }
        let collected = resp.into_body().collect().await.unwrap();
        collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .map(|v| v.to_str().unwrap().to_string())
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn scheduler_grpc_accepts_compressed_requests() {
        let scheduler = test_scheduler();
        let raw = mimir_proto::schedulerpb::NotifyQuerierShutdownRequest {
            querier_id: "querier-1".to_string(),
        }
        .encode_to_vec();

        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&raw).unwrap();
        let gz = gz.finish().unwrap();
        assert_eq!(
            notify_shutdown(&scheduler, Some("gzip"), frame(&gz, true), 100 << 20).await,
            "0"
        );

        let sn = mimir_proto::snappy::compress_framed(&raw).unwrap();
        assert_eq!(
            notify_shutdown(&scheduler, Some("snappy"), frame(&sn, true), 100 << 20).await,
            "0"
        );

        let s2 = mimir_proto::s2::compress_framed(&raw).unwrap();
        assert_eq!(
            notify_shutdown(&scheduler, Some("s2"), frame(&s2, true), 100 << 20).await,
            "0"
        );

        // zstd is not registered in Go Mimir: grpc-go answers Unimplemented.
        let zs = zstd::encode_all(raw.as_slice(), 0).unwrap();
        assert_eq!(
            notify_shutdown(&scheduler, Some("zstd"), frame(&zs, true), 100 << 20).await,
            "12"
        );
    }

    #[tokio::test]
    async fn scheduler_grpc_uses_server_max_recv_msg_size() {
        let scheduler = test_scheduler();
        let raw = mimir_proto::schedulerpb::NotifyQuerierShutdownRequest {
            querier_id: "q".repeat(5 << 20),
        }
        .encode_to_vec();
        assert_eq!(
            notify_shutdown(&scheduler, None, frame(&raw, false), 100 << 20).await,
            "0"
        );
        assert_eq!(
            notify_shutdown(&scheduler, None, frame(&raw, false), 1 << 20).await,
            "8"
        );
    }

    #[test]
    fn scheduler_ring_forwards_consul_etcd_and_multi_subconfigs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mimir.yaml");
        std::fs::write(
            &path,
            "query_scheduler:
  service_discovery_mode: ring
  ring:
    kvstore:
      store: etcd
      prefix: qs/
      consul:
        host: consul.qs:8500
      etcd:
        endpoints: [e1:2379, e2:2379]
        username: u1
      multi:
        primary: etcd
        secondary: consul
",
        )
        .unwrap();
        let outcome = crate::cli::parse_cli_for_run(
            "mimir",
            &[
                format!("-config.file={}", path.display()),
                "-target=query-scheduler".to_string(),
            ],
        );
        let cfg = outcome.config.expect("parse config");
        let sc = scheduler_config(&cfg).unwrap();
        let kv = &sc.discovery.ring.kvstore;
        assert_eq!(kv.store, "etcd");
        assert_eq!(kv.prefix, "qs/");
        assert_eq!(kv.consul.host, "consul.qs:8500");
        assert_eq!(
            kv.etcd.endpoints,
            vec!["e1:2379".to_string(), "e2:2379".to_string()]
        );
        assert_eq!(kv.etcd.username, "u1");
        assert_eq!(kv.multi.primary, "etcd");
        assert_eq!(kv.multi.secondary, "consul");
    }

    #[test]
    fn scheduler_grpc_client_flags_and_ring_interface_names_reach_config() {
        let args: Vec<String> = [
            "-target=query-scheduler",
            "-query-scheduler.grpc-client-config.grpc-max-recv-msg-size=1000",
            "-query-scheduler.grpc-client-config.grpc-max-send-msg-size=2000",
            "-query-scheduler.grpc-client-config.grpc-compression=snappy",
            "-query-scheduler.grpc-client-config.initial-stream-window-size=1MiB",
            "-query-scheduler.grpc-client-config.initial-connection-window-size=2MiB",
            "-query-scheduler.grpc-client-config.tls-enabled=true",
            "-query-scheduler.grpc-client-config.tls-cert-path=/tls/cert",
            "-query-scheduler.grpc-client-config.tls-key-path=/tls/key",
            "-query-scheduler.grpc-client-config.tls-ca-path=/tls/ca",
            "-query-scheduler.grpc-client-config.tls-server-name=sched.example.com",
            "-query-scheduler.grpc-client-config.tls-insecure-skip-verify=true",
            "-query-scheduler.grpc-client-config.tls-cipher-suites=TLS_AES_128_GCM_SHA256",
            "-query-scheduler.grpc-client-config.tls-min-version=VersionTLS12",
            "-query-scheduler.grpc-client-config.connect-timeout=7s",
            "-query-scheduler.grpc-client-config.keepalive-time=31s",
            "-query-scheduler.grpc-client-config.keepalive-timeout=11s",
            "-query-scheduler.grpc-client-config.cluster-validation.label=cluster-a",
            "-query-scheduler.ring.instance-interface-names=ethA",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let outcome = crate::cli::parse_cli_for_run("mimir", &args);
        let cfg = outcome
            .config
            .unwrap_or_else(|| panic!("{}", outcome.stderr));
        let sc = scheduler_config(&cfg).unwrap();
        let g = &sc.grpc_client_config;
        assert_eq!(g.max_recv_msg_size, 1000);
        assert_eq!(g.max_send_msg_size, 2000);
        assert_eq!(g.grpc_compression, "snappy");
        assert_eq!(g.initial_stream_window_size, 1048576);
        assert_eq!(g.initial_connection_window_size, 2097152);
        assert!(g.tls_enabled);
        assert_eq!(g.tls_cert_path, "/tls/cert");
        assert_eq!(g.tls_key_path, "/tls/key");
        assert_eq!(g.tls_ca_path, "/tls/ca");
        assert_eq!(g.tls_server_name, "sched.example.com");
        assert!(g.tls_insecure_skip_verify);
        assert_eq!(g.tls_cipher_suites, "TLS_AES_128_GCM_SHA256");
        assert_eq!(g.tls_min_version, "VersionTLS12");
        assert_eq!(g.connect_timeout, Duration::from_secs(7));
        assert_eq!(g.keepalive_time, Duration::from_secs(31));
        assert_eq!(g.keepalive_timeout, Duration::from_secs(11));
        assert_eq!(g.cluster_validation_label, "cluster-a");
        assert!(sc
            .discovery
            .ring
            .instance_interface_names
            .contains(&"ethA".to_string()));
    }
}
