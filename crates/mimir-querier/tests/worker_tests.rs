#![allow(warnings)]

//! Tests for pkg/querier/worker/worker.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use mimir_common::services::{
    start_and_await_running, stop_and_await_terminated, Service, ServiceContext,
};
use mimir_proto::grpcclient::Config as GrpcClientConfig;
use mimir_querier::worker::config::Config;
use mimir_querier::worker::context::{nop_logger, WorkerContext};
use mimir_querier::worker::processor::{Connection, Processor};
use mimir_querier::worker::worker::{
    get_desired_concurrency, instance_added, new_querier_worker_with_processor,
    MIN_CONCURRENCY_PER_QUEUE,
};
use mimir_scheduler::schedulerdiscovery::Instance;

struct MockProcessor;

#[async_trait]
impl Processor for MockProcessor {
    async fn process_queries_on_single_stream(
        &self,
        ctx: &WorkerContext,
        _conn: &Connection,
        _address: &str,
    ) {
        while !ctx.is_canceled() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn notify_shutdown(&self, _ctx: &WorkerContext, _conn: &Connection, _address: &str) {}
}

fn test_worker(
    max_concurrent_requests: usize,
) -> Arc<mimir_querier::worker::worker::QuerierWorker> {
    new_querier_worker_with_processor(
        GrpcClientConfig::default(),
        max_concurrent_requests,
        nop_logger(),
        Arc::new(MockProcessor),
        None,
        Vec::new(),
        None,
    )
    .unwrap()
}

fn concurrent_processors(worker: &mimir_querier::worker::worker::QuerierWorker) -> i32 {
    worker
        .state
        .managers
        .lock()
        .values()
        .map(|manager| manager.current_processors())
        .sum()
}

async fn wait_for_concurrency(
    worker: &mimir_querier::worker::worker::QuerierWorker,
    expected: i32,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let actual = concurrent_processors(worker);
        if actual == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "expected {expected} processors, got {actual}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// Upstream: pkg/querier/worker/worker_test.go::TestConfig_Validate
#[test]
fn test_config_validate() {
    let default_cfg = Config::default();
    assert!(default_cfg.validate().is_ok());

    let with_address = Config {
        scheduler_address: "localhost:9095".to_string(),
        ..Config::default()
    };
    assert!(with_address.validate().is_ok());

    let with_ring = Config {
        query_scheduler_discovery: mimir_scheduler::schedulerdiscovery::Config {
            service_discovery_mode: mimir_scheduler::schedulerdiscovery::ModeRing.to_string(),
            ..Default::default()
        },
        ..Config::default()
    };
    assert!(with_ring.validate().is_ok());

    let ring_and_address = Config {
        scheduler_address: "localhost:9095".to_string(),
        ..with_ring
    };
    let err = ring_and_address.validate().unwrap_err();
    assert!(err.contains(
        "scheduler address cannot be specified when query-scheduler service discovery mode is set to 'ring'"
    ));
}

// Upstream: pkg/querier/worker/worker_test.go::TestConfig_IsSchedulerConfigured
#[test]
fn test_config_is_scheduler_configured() {
    assert!(!Config::default().is_scheduler_configured());

    let address = Config {
        scheduler_address: "localhost:9095".to_string(),
        ..Config::default()
    };
    assert!(address.is_scheduler_configured());

    let dns = Config {
        query_scheduler_discovery: mimir_scheduler::schedulerdiscovery::Config {
            service_discovery_mode: mimir_scheduler::schedulerdiscovery::ModeDNS.to_string(),
            ..Default::default()
        },
        ..Config::default()
    };
    assert!(!dns.is_scheduler_configured());

    let ring = Config {
        query_scheduler_discovery: mimir_scheduler::schedulerdiscovery::Config {
            service_discovery_mode: mimir_scheduler::schedulerdiscovery::ModeRing.to_string(),
            ..Default::default()
        },
        ..Config::default()
    };
    assert!(ring.is_scheduler_configured());
}

// Upstream: pkg/querier/worker/worker_test.go::TestResetConcurrency
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_reset_concurrency() {
    let cases = [
        (0, 2, 2, 8),
        (0, 2, 1, 8),
        (19, 4, 4, 19),
        (9, 4, 2, 17),
        (12, 2, 2, 12),
        (12, 4, 2, 20),
    ];

    for (max_concurrent, num_targets, num_in_use, expected) in cases {
        let worker = test_worker(max_concurrent);
        let service = worker.clone();
        let service_trait: Arc<dyn Service> = service;
        start_and_await_running(ServiceContext::background(), service_trait.as_ref())
            .await
            .unwrap();

        for i in 0..num_targets {
            instance_added(
                &worker.state,
                Instance {
                    address: format!("127.0.0.1:{i}"),
                    in_use: i < num_in_use,
                },
            );
        }

        wait_for_concurrency(&worker, expected).await;
        stop_and_await_terminated(ServiceContext::background(), service_trait.as_ref())
            .await
            .unwrap();
        assert_eq!(concurrent_processors(&worker), 0);
    }
}

// Upstream: pkg/querier/worker/worker_test.go::TestQuerierWorker_getDesiredConcurrency
#[test]
fn test_querier_worker_get_desired_concurrency() {
    let instances = vec![
        Instance {
            address: "1.1.1.1".to_string(),
            in_use: true,
        },
        Instance {
            address: "2.2.2.2".to_string(),
            in_use: false,
        },
        Instance {
            address: "3.3.3.3".to_string(),
            in_use: true,
        },
        Instance {
            address: "4.4.4.4".to_string(),
            in_use: false,
        },
    ];

    for (max_concurrent, expected) in [
        (
            12,
            HashMap::from([
                ("1.1.1.1".to_string(), 6),
                ("2.2.2.2".to_string(), MIN_CONCURRENCY_PER_QUEUE),
                ("3.3.3.3".to_string(), 6),
                ("4.4.4.4".to_string(), MIN_CONCURRENCY_PER_QUEUE),
            ]),
        ),
        (
            0,
            HashMap::from([
                ("1.1.1.1".to_string(), MIN_CONCURRENCY_PER_QUEUE),
                ("2.2.2.2".to_string(), MIN_CONCURRENCY_PER_QUEUE),
                ("3.3.3.3".to_string(), MIN_CONCURRENCY_PER_QUEUE),
                ("4.4.4.4".to_string(), MIN_CONCURRENCY_PER_QUEUE),
            ]),
        ),
        (
            2,
            HashMap::from([
                ("1.1.1.1".to_string(), MIN_CONCURRENCY_PER_QUEUE),
                ("2.2.2.2".to_string(), MIN_CONCURRENCY_PER_QUEUE),
                ("3.3.3.3".to_string(), MIN_CONCURRENCY_PER_QUEUE),
                ("4.4.4.4".to_string(), MIN_CONCURRENCY_PER_QUEUE),
            ]),
        ),
    ] {
        let worker = test_worker(max_concurrent);
        {
            let mut current = worker.state.instances.lock();
            for instance in &instances {
                current.insert(instance.address.clone(), instance.clone());
            }
        }
        assert_eq!(get_desired_concurrency(&worker.state), expected);
    }

    let worker = test_worker(2);
    assert!(get_desired_concurrency(&worker.state).is_empty());
}

struct NopHandler;

#[async_trait]
impl mimir_querier::worker::processor::RequestHandler for NopHandler {
    async fn handle(
        &self,
        _ctx: &WorkerContext,
        _request: &mimir_proto::httpgrpcpb::HttpRequest,
    ) -> Result<mimir_proto::httpgrpcpb::HttpResponse, Box<dyn std::error::Error + Send + Sync>>
    {
        Ok(mimir_proto::httpgrpcpb::HttpResponse::default())
    }
}

#[async_trait]
impl mimir_querier::worker::processor::ProtobufRequestHandler for NopHandler {
    async fn handle_protobuf(
        &self,
        _ctx: &WorkerContext,
        _payload: Option<&mimir_proto::prost_types::Any>,
        _metadata: mimir_common::propagation::MapCarrier,
        _stream: Arc<dyn mimir_querier::worker::stream_writer::QueryResultWriter>,
    ) {
    }
}

// SCH-17: worker.go hands its registerer to schedulerdiscovery.New, so the ring-mode
// query-scheduler client registers its ring metrics under component "querier".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_scheduler_discovery_registers_ring_client_metrics() {
    let mut cfg = Config {
        querier_id: "querier-1".to_string(),
        query_scheduler_discovery: mimir_scheduler::schedulerdiscovery::Config {
            service_discovery_mode: mimir_scheduler::schedulerdiscovery::ModeRing.to_string(),
            ..Default::default()
        },
        ..Config::default()
    };
    cfg.query_scheduler_discovery.ring.kvstore.store = "inmemory".into();
    cfg.query_scheduler_discovery.ring.kvstore.prefix =
        "test/querier_worker_discovery_metrics/".into();
    let registry = prometheus::Registry::new();
    let worker = mimir_querier::worker::worker::new_querier_worker(
        cfg,
        Arc::new(NopHandler),
        Arc::new(NopHandler),
        nop_logger(),
        Some(&registry),
        None,
    )
    .unwrap();
    let ctx = ServiceContext::background();
    start_and_await_running(ctx.clone(), worker.as_ref())
        .await
        .unwrap();
    let families = registry.gather();
    let ring_metric = families.iter().find(|f| {
        f.get_name().starts_with("cortex_ring_")
            && f.get_metric().iter().any(|m| {
                m.get_label().iter().any(|l| {
                    l.get_name() == "name" && l.get_value() == "querier-query-scheduler-client"
                })
            })
    });
    assert!(
        ring_metric.is_some(),
        "no ring client metric registered: {:?}",
        families
            .iter()
            .map(|f| f.get_name().to_string())
            .collect::<Vec<_>>()
    );
    stop_and_await_terminated(ctx, worker.as_ref())
        .await
        .unwrap();
}
