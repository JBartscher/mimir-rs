#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Ported tests for pkg/querier/querier_ring.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::services::{
    start_and_await_running, stop_and_await_terminated, Service, ServiceContext, State,
};
use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState};
use mimir_querier::querier_ring::{
    maximum_supported_query_plan_version, wait_for_queriers_in_ring_with_failures,
    QueryPlanVersionError, RingQueryPlanVersionProvider, RingService,
    CALCULATED_MAX_SUPPORTED_VERSION_METRIC, EXPECTED_MAX_SUPPORTED_VERSION_METRIC,
    MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION, MAX_SUPPORTED_QUERY_PLAN_VERSION, QUERIER_RING_KEY,
};
use mimir_ring::kv::cas_typed;
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
use mimir_ring::ring::{Ring, RingSettings};
use prometheus::Registry;
use tokio::sync::mpsc;

fn instance(id: &str, state: InstanceState, version: Option<u64>, unhealthy: bool) -> InstanceDesc {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let versions = version
        .map(|version| HashMap::from([(MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION, version)]))
        .unwrap_or_default();
    InstanceDesc {
        id: id.to_string(),
        addr: format!("127.0.0.1:{}", id.len()),
        state: state as i32,
        timestamp: if unhealthy { now - 3600 } else { now },
        versions,
        ..Default::default()
    }
}

fn ring_with(instances: Vec<InstanceDesc>) -> Arc<Ring> {
    let desc = Desc {
        ingesters: instances
            .into_iter()
            .map(|instance| (instance.id.clone(), instance))
            .collect(),
    };
    Ring::from_desc(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: 1,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: false,
        },
        desc,
        Arc::new(DefaultReplicationStrategy),
    )
    .unwrap()
}

fn gauge_value(registry: &Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .unwrap_or_else(|| panic!("metric {name} not found"))
        .get_metric()[0]
        .get_gauge()
        .get_value()
}

// Upstream: pkg/querier/querier_ring_test.go::TestRingQueryPlanVersionProvider
#[test]
fn test_ring_query_plan_version_provider() {
    struct Case {
        name: &'static str,
        instances: Vec<InstanceDesc>,
        expected: Result<u64, QueryPlanVersionError>,
    }
    let v = |version| Some(version);
    let cases = vec![
        Case {
            name: "no instances in the ring",
            instances: vec![],
            expected: Err(QueryPlanVersionError::Ring("empty ring".into())),
        },
        Case {
            name: "one instance in the ring, has version but is unhealthy",
            instances: vec![instance("a", InstanceState::Active, v(123), true)],
            expected: Err(QueryPlanVersionError::NoHealthyQueriers),
        },
        Case {
            name: "many instances in the ring, all have versions but all are unhealthy",
            instances: vec![
                instance("a", InstanceState::Active, v(123), true),
                instance("b", InstanceState::Leaving, v(124), true),
            ],
            expected: Err(QueryPlanVersionError::NoHealthyQueriers),
        },
        Case {
            name: "many instances in the ring, only the unhealthy ones have a lower version",
            instances: vec![
                instance("a", InstanceState::Active, v(122), true),
                instance("b", InstanceState::Active, v(123), false),
            ],
            expected: Ok(123),
        },
        Case {
            name: "one instance in the ring, has no version",
            instances: vec![instance("a", InstanceState::Active, None, false)],
            expected: Err(QueryPlanVersionError::MissingVersion),
        },
        Case {
            name: "one instance in the ring, has version and is active",
            instances: vec![instance("a", InstanceState::Active, v(123), false)],
            expected: Ok(123),
        },
        Case {
            name: "one instance in the ring, has version and is joining",
            instances: vec![instance("a", InstanceState::Joining, v(123), false)],
            expected: Ok(123),
        },
        Case {
            name: "one instance in the ring, has version and is leaving",
            instances: vec![instance("a", InstanceState::Leaving, v(123), false)],
            expected: Ok(123),
        },
        Case {
            name: "one instance in the ring, has version and is pending",
            instances: vec![instance("a", InstanceState::Pending, v(123), false)],
            expected: Ok(123),
        },
        Case {
            name: "many instances in the ring, all have no version",
            instances: vec![
                instance("a", InstanceState::Active, None, false),
                instance("b", InstanceState::Active, None, false),
                instance("c", InstanceState::Active, None, false),
            ],
            expected: Err(QueryPlanVersionError::MissingVersion),
        },
        Case {
            name: "many instances in the ring, some have no version",
            instances: vec![
                instance("a", InstanceState::Active, None, false),
                instance("b", InstanceState::Active, v(123), false),
                instance("c", InstanceState::Active, None, false),
            ],
            expected: Err(QueryPlanVersionError::MissingVersion),
        },
        Case {
            name: "many instances in the ring, all have the same version",
            instances: vec![
                instance("a", InstanceState::Active, v(123), false),
                instance("b", InstanceState::Active, v(123), false),
                instance("c", InstanceState::Active, v(123), false),
            ],
            expected: Ok(123),
        },
        Case {
            name: "many instances in the ring, each have different versions",
            instances: vec![
                instance("a", InstanceState::Active, v(122), false),
                instance("b", InstanceState::Active, v(123), false),
                instance("c", InstanceState::Active, v(124), false),
            ],
            expected: Ok(122),
        },
    ];

    for case in cases {
        let ring = ring_with(case.instances);
        let registry = Registry::new();
        let provider = RingQueryPlanVersionProvider::new(Arc::clone(&ring), Some(&registry));
        assert_eq!(
            provider.version_for("tenant"),
            case.expected,
            "{}",
            case.name
        );
        assert_eq!(
            maximum_supported_query_plan_version(ring.as_ref()),
            case.expected,
            "{}",
            case.name
        );

        let expected_gauge = match &case.expected {
            Ok(version) => *version as f64,
            Err(_) => -1.0,
        };
        assert_eq!(
            gauge_value(&registry, CALCULATED_MAX_SUPPORTED_VERSION_METRIC),
            expected_gauge,
            "{}",
            case.name
        );
        assert_eq!(
            gauge_value(&registry, EXPECTED_MAX_SUPPORTED_VERSION_METRIC),
            MAX_SUPPORTED_QUERY_PLAN_VERSION as f64,
            "{}",
            case.name
        );
    }
}

fn setup_ring(wait_timeout: Duration) -> (Arc<InMemoryKv>, Arc<Ring>, Arc<RingService>) {
    let store = Arc::new(InMemoryKv::new(ring_desc_codec()));
    let ring = Ring::with_store_and_strategy(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: 1,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: false,
        },
        "querier-test",
        QUERIER_RING_KEY,
        store.clone(),
        Arc::new(DefaultReplicationStrategy),
        None,
    )
    .unwrap();
    let service = Arc::new(RingService::new(Arc::clone(&ring), wait_timeout, None));
    (store, ring, service)
}

fn versioned_instance(unhealthy: bool) -> InstanceDesc {
    instance(
        "querier-0",
        InstanceState::Active,
        Some(MAX_SUPPORTED_QUERY_PLAN_VERSION),
        unhealthy,
    )
}

async fn add_querier(store: &Arc<InMemoryKv>, instance: InstanceDesc) {
    let id = instance.id.clone();
    cas_typed::<Desc, _>(store.as_ref(), QUERIER_RING_KEY, move |_| {
        let mut desc = Desc::default();
        desc.ingesters.insert(id.clone(), instance.clone());
        Ok(Some((desc, true)))
    })
    .await
    .unwrap();
}

// Upstream: pkg/querier/querier_ring_test.go::TestRingService_WaitsForQueriersInRing
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_ring_service_waits_for_queriers_in_ring() {
    let ctx = ServiceContext::background();

    // Doesn't become running until a querier joins the ring.
    let (store, _ring, svc) = setup_ring(Duration::from_secs(60));
    svc.start_async(ctx.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(svc.state(), State::Starting);
    add_querier(&store, versioned_instance(false)).await;
    tokio::time::timeout(Duration::from_secs(2), svc.await_running_ctx(ctx.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(svc.state(), State::Running);
    stop_and_await_terminated(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();

    // Doesn't become running while the ring holds only unhealthy queriers.
    let (store, _ring, svc) = setup_ring(Duration::from_secs(60));
    add_querier(&store, versioned_instance(true)).await;
    svc.start_async(ctx.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(svc.state(), State::Starting);
    stop_and_await_terminated(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();

    // Becomes running once the wait times out, even if the ring is empty.
    let (_store, _ring, svc) = setup_ring(Duration::from_millis(100));
    start_and_await_running(ctx.clone(), svc.as_ref())
        .await
        .unwrap();
    assert_eq!(svc.state(), State::Running);
    stop_and_await_terminated(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();

    // Fails immediately if the ring client fails while still waiting.
    let (_store, ring, _svc) = setup_ring(Duration::from_secs(60));
    let ring_client = Arc::clone(&ring).into_service();
    start_and_await_running(ctx.clone(), ring_client.as_ref())
        .await
        .unwrap();
    let (failures_tx, mut failures_rx) = mpsc::unbounded_channel::<String>();
    let wait_ring = Arc::clone(&ring);
    let wait_ctx = ctx.clone();
    let waiter = tokio::spawn(async move {
        wait_for_queriers_in_ring_with_failures(
            &wait_ctx,
            &wait_ring,
            Duration::from_secs(60),
            &mut failures_rx,
        )
        .await
    });
    failures_tx
        .send("ring client exploded".to_string())
        .unwrap();
    let err = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(err, "querier ring client failed: ring client exploded");
    stop_and_await_terminated(ServiceContext::background(), ring_client.as_ref())
        .await
        .unwrap();

    // Terminates cleanly and stops the ring client when stopped while still waiting.
    let (_store, _ring, svc) = setup_ring(Duration::from_secs(60));
    svc.start_async(ctx.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(svc.state(), State::Starting);
    stop_and_await_terminated(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();
    assert_eq!(svc.state(), State::Terminated);
    assert_eq!(svc.ring_client().state(), State::Terminated);
}
