#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_queryable_compartments_test.go.

mod support;

use std::sync::Arc;

use mimir_common::compartments::Router;
use mimir_config::{CompartmentsConfig, CompartmentsReadConfig};
use mimir_querier::blocks_store_queryable::{
    BlocksStoreCompartment, BlocksStoreQuerier, BlocksStoreQueryableMetrics,
};
use mimir_storage::tsdb_blocks::bucketindex::Blocks;
use prometheus::Registry;
use support::{MockClient, MockFinder, MockStore};

const TENANT: &str = "user-1";

fn metric_name_for_compartment(router: &Router, compartment: usize) -> String {
    for i in 0..100_000 {
        let name = format!("metric_{i}");
        if router.compartment_for_metric(TENANT, &name) == compartment {
            return name;
        }
    }
    panic!("no metric name maps to compartment {compartment}");
}

fn compartments_config(num: usize) -> CompartmentsConfig {
    CompartmentsConfig {
        enabled: true,
        read: CompartmentsReadConfig {
            num_compartments: num as i64,
        },
        write: Default::default(),
    }
}

fn test_querier(
    finders: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>>,
    stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>>,
    registry: &Registry,
    min_t: i64,
    max_t: i64,
) -> BlocksStoreQuerier {
    support::querier_with_compartments(
        finders,
        stores,
        compartments_config(2),
        Some(registry),
        min_t,
        max_t,
    )
}

fn assert_compartments_hit(registry: &Registry, expected: usize) {
    let (count, sum) =
        support::metric_histogram(registry, "cortex_querier_compartments_hit_per_query");
    assert_eq!(count, 1);
    assert_eq!(sum, expected as f64);
}

fn assert_store_gateway_instances_hit(registry: &Registry, expected_count: u64, expected_sum: f64) {
    let (count, sum) = support::metric_histogram(
        registry,
        "cortex_querier_storegateway_instances_hit_per_query",
    );
    assert_eq!(count, expected_count);
    assert_eq!(sum, expected_sum);
}

fn no_blocks_finder() -> Arc<MockFinder> {
    Arc::new(MockFinder::new(Ok((
        Blocks::default(),
        Some(support::meta()),
    ))))
}

// Upstream: pkg/querier/blocks_store_queryable_compartments_test.go::TestBlocksStoreQuerier_Compartments_LabelNames
#[test]
fn test_blocks_store_querier_compartments_label_names() {
    let min_t = 10;
    let max_t = 20;
    let router = Router::new(2);

    for compartment in 0..2 {
        let finder = no_blocks_finder();
        let other = no_blocks_finder();
        let finders: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>> =
            if compartment == 0 {
                vec![finder.clone(), other.clone()]
            } else {
                vec![other.clone(), finder.clone()]
            };
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![])),
            Arc::new(MockStore::new(vec![])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(finders, stores, &registry, min_t, max_t);
        let matcher = support::eq(
            "__name__",
            &metric_name_for_compartment(&router, compartment),
        );
        let (_, _) = q.label_names(&support::ctx(), 0, &[matcher]).unwrap();
        assert_eq!(
            *finder.calls.lock().unwrap(),
            vec![(TENANT.to_string(), min_t, max_t)]
        );
        assert!(other.calls.lock().unwrap().is_empty());
        assert_compartments_hit(&registry, 1);
        assert_store_gateway_instances_hit(&registry, 1, 0.0);
    }

    {
        let f0 = no_blocks_finder();
        let f1 = no_blocks_finder();
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![])),
            Arc::new(MockStore::new(vec![])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(
            vec![f0.clone(), f1.clone()],
            stores,
            &registry,
            min_t,
            max_t,
        );
        let (_, _) = q
            .label_names(&support::ctx(), 0, &[support::eq("job", "test")])
            .unwrap();
        assert_eq!(
            *f0.calls.lock().unwrap(),
            vec![(TENANT.to_string(), min_t, max_t)]
        );
        assert_eq!(
            *f1.calls.lock().unwrap(),
            vec![(TENANT.to_string(), min_t, max_t)]
        );
        assert_compartments_hit(&registry, 2);
        assert_store_gateway_instances_hit(&registry, 1, 0.0);
    }

    {
        let name0 = metric_name_for_compartment(&router, 0);
        let name1 = metric_name_for_compartment(&router, 1);
        let f0 = no_blocks_finder();
        let f1 = no_blocks_finder();
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![])),
            Arc::new(MockStore::new(vec![])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(
            vec![f0.clone(), f1.clone()],
            stores,
            &registry,
            min_t,
            max_t,
        );
        let (_, _) = q
            .label_names(
                &support::ctx(),
                0,
                &[support::regex("__name__", &format!("{name0}|{name1}"))],
            )
            .unwrap();
        assert_eq!(f0.calls.lock().unwrap().len(), 1);
        assert_eq!(f1.calls.lock().unwrap().len(), 1);
        assert_compartments_hit(&registry, 2);
        assert_store_gateway_instances_hit(&registry, 1, 0.0);
    }

    {
        let name0 = metric_name_for_compartment(&router, 0);
        let mut name0b = String::new();
        for i in 0..100_000 {
            let name = format!("other_{i}");
            if router.compartment_for_metric(TENANT, &name) == 0 {
                name0b = name;
                break;
            }
        }
        let f0 = no_blocks_finder();
        let f1 = no_blocks_finder();
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![])),
            Arc::new(MockStore::new(vec![])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(
            vec![f0.clone(), f1.clone()],
            stores,
            &registry,
            min_t,
            max_t,
        );
        let (_, _) = q
            .label_names(
                &support::ctx(),
                0,
                &[support::regex("__name__", &format!("{name0}|{name0b}"))],
            )
            .unwrap();
        assert_eq!(f0.calls.lock().unwrap().len(), 1);
        assert!(f1.calls.lock().unwrap().is_empty());
        assert_compartments_hit(&registry, 1);
        assert_store_gateway_instances_hit(&registry, 1, 0.0);
    }

    {
        let block0 = ulid::Ulid::from_parts(1, 0);
        let block1 = ulid::Ulid::from_parts(2, 0);
        let f0 = Arc::new(MockFinder::new(Ok((
            Blocks(vec![support::block(1)]),
            Some(support::meta()),
        ))));
        let f1 = Arc::new(MockFinder::new(Ok((
            Blocks(vec![support::block(2)]),
            Some(support::meta()),
        ))));
        let client0 = Arc::new(MockClient {
            remote_addr: "1.1.1.1".into(),
            label_names: support::label_names_response(
                &["label_from_compartment_0", "shared_label"],
                &[block0],
            ),
            ..Default::default()
        });
        let client1 = Arc::new(MockClient {
            remote_addr: "2.2.2.2".into(),
            label_names: support::label_names_response(
                &["label_from_compartment_1", "shared_label"],
                &[block1],
            ),
            ..Default::default()
        });
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![support::store_clients(vec![(
                client0,
                vec![vec![block0]],
            )])])),
            Arc::new(MockStore::new(vec![support::store_clients(vec![(
                client1,
                vec![vec![block1]],
            )])])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(vec![f0, f1], stores, &registry, min_t, max_t);
        let (names, _) = q.label_names(&support::ctx(), 0, &[]).unwrap();
        assert_eq!(
            names,
            vec![
                "label_from_compartment_0",
                "label_from_compartment_1",
                "shared_label"
            ]
        );
        assert_compartments_hit(&registry, 2);
        assert_store_gateway_instances_hit(&registry, 1, 2.0);
    }

    {
        let finder = no_blocks_finder();
        let q = BlocksStoreQuerier {
            min_t,
            max_t,
            compartments: vec![BlocksStoreCompartment::from_arcs(
                finder.clone(),
                Arc::new(MockStore::new(vec![])),
            )],
            router: None,
            dynamic_replication: Arc::new(
                mimir_storegateway::dynamic_replication::NopDynamicReplication::new(3),
            ),
            metrics: Arc::new(BlocksStoreQueryableMetrics::new(
                CompartmentsConfig::default(),
                Some(&Registry::new()),
            )),
            limits: Arc::new(|_tenant_id: &str| std::time::Duration::ZERO),
            consistency: Arc::new(
                mimir_querier::blocks_consistency_checker::BlocksConsistency::new(
                    Default::default(),
                    None,
                ),
            ),
            streaming_chunks_batch_size: 0,
            query_store_after: Default::default(),
            closed: false,
            closed_atomic: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stream_readers: Arc::new(std::sync::Mutex::new(Vec::new())),
            cancel: mimir_querier::block_streaming::StreamContext::background(),
        };
        let mut q = q;
        let (_, _) = q
            .label_names(&support::ctx(), 0, &[support::eq("__name__", "anything")])
            .unwrap();
        assert_eq!(
            *finder.calls.lock().unwrap(),
            vec![(TENANT.to_string(), min_t, max_t)]
        );
        let registry = Registry::new();
        assert_eq!(
            registry
                .gather()
                .iter()
                .filter(|family| family.get_name() == "cortex_querier_compartments_hit_per_query")
                .count(),
            0
        );
        let _ = &q;
    }
}

// Upstream: pkg/querier/blocks_store_queryable_compartments_test.go::TestBlocksStoreQuerier_Compartments_LabelValues
#[test]
fn test_blocks_store_querier_compartments_label_values() {
    let min_t = 10;
    let max_t = 20;
    let router = Router::new(2);

    for compartment in 0..2 {
        let finder = no_blocks_finder();
        let other = no_blocks_finder();
        let finders: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksFinder>> =
            if compartment == 0 {
                vec![finder.clone(), other.clone()]
            } else {
                vec![other.clone(), finder.clone()]
            };
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![])),
            Arc::new(MockStore::new(vec![])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(finders, stores, &registry, min_t, max_t);
        let matcher = support::eq(
            "__name__",
            &metric_name_for_compartment(&router, compartment),
        );
        let (_, _) = q
            .label_values(&support::ctx(), "some_label", 0, &[matcher])
            .unwrap();
        assert_eq!(
            *finder.calls.lock().unwrap(),
            vec![(TENANT.to_string(), min_t, max_t)]
        );
        assert!(other.calls.lock().unwrap().is_empty());
        assert_compartments_hit(&registry, 1);
        assert_store_gateway_instances_hit(&registry, 1, 0.0);
    }

    {
        let f0 = no_blocks_finder();
        let f1 = no_blocks_finder();
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![])),
            Arc::new(MockStore::new(vec![])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(
            vec![f0.clone(), f1.clone()],
            stores,
            &registry,
            min_t,
            max_t,
        );
        let (_, _) = q
            .label_values(
                &support::ctx(),
                "some_label",
                0,
                &[support::eq("job", "test")],
            )
            .unwrap();
        assert_eq!(f0.calls.lock().unwrap().len(), 1);
        assert_eq!(f1.calls.lock().unwrap().len(), 1);
        assert_compartments_hit(&registry, 2);
        assert_store_gateway_instances_hit(&registry, 1, 0.0);
    }

    {
        let name0 = metric_name_for_compartment(&router, 0);
        let name1 = metric_name_for_compartment(&router, 1);
        let f0 = no_blocks_finder();
        let f1 = no_blocks_finder();
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![])),
            Arc::new(MockStore::new(vec![])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(
            vec![f0.clone(), f1.clone()],
            stores,
            &registry,
            min_t,
            max_t,
        );
        let (_, _) = q
            .label_values(
                &support::ctx(),
                "some_label",
                0,
                &[support::regex("__name__", &format!("{name0}|{name1}"))],
            )
            .unwrap();
        assert_eq!(f0.calls.lock().unwrap().len(), 1);
        assert_eq!(f1.calls.lock().unwrap().len(), 1);
        assert_compartments_hit(&registry, 2);
        assert_store_gateway_instances_hit(&registry, 1, 0.0);
    }

    {
        let name0 = metric_name_for_compartment(&router, 0);
        let mut name0b = String::new();
        for i in 0..100_000 {
            let name = format!("other_{i}");
            if router.compartment_for_metric(TENANT, &name) == 0 {
                name0b = name;
                break;
            }
        }
        let f0 = no_blocks_finder();
        let f1 = no_blocks_finder();
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![])),
            Arc::new(MockStore::new(vec![])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(
            vec![f0.clone(), f1.clone()],
            stores,
            &registry,
            min_t,
            max_t,
        );
        let (_, _) = q
            .label_values(
                &support::ctx(),
                "some_label",
                0,
                &[support::regex("__name__", &format!("{name0}|{name0b}"))],
            )
            .unwrap();
        assert_eq!(f0.calls.lock().unwrap().len(), 1);
        assert!(f1.calls.lock().unwrap().is_empty());
        assert_compartments_hit(&registry, 1);
        assert_store_gateway_instances_hit(&registry, 1, 0.0);
    }

    {
        let block0 = ulid::Ulid::from_parts(1, 0);
        let block1 = ulid::Ulid::from_parts(2, 0);
        let f0 = Arc::new(MockFinder::new(Ok((
            Blocks(vec![support::block(1)]),
            Some(support::meta()),
        ))));
        let f1 = Arc::new(MockFinder::new(Ok((
            Blocks(vec![support::block(2)]),
            Some(support::meta()),
        ))));
        let client0 = Arc::new(MockClient {
            remote_addr: "1.1.1.1".into(),
            label_values: support::label_values_response(
                &["shared_value", "value_from_compartment_0"],
                &[block0],
            ),
            ..Default::default()
        });
        let client1 = Arc::new(MockClient {
            remote_addr: "2.2.2.2".into(),
            label_values: support::label_values_response(
                &["shared_value", "value_from_compartment_1"],
                &[block1],
            ),
            ..Default::default()
        });
        let stores: Vec<Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreSet>> = vec![
            Arc::new(MockStore::new(vec![support::store_clients(vec![(
                client0,
                vec![vec![block0]],
            )])])),
            Arc::new(MockStore::new(vec![support::store_clients(vec![(
                client1,
                vec![vec![block1]],
            )])])),
        ];
        let registry = Registry::new();
        let mut q = test_querier(vec![f0, f1], stores, &registry, min_t, max_t);
        let (values, _) = q
            .label_values(&support::ctx(), "some_label", 0, &[])
            .unwrap();
        assert_eq!(
            values,
            vec![
                "shared_value",
                "value_from_compartment_0",
                "value_from_compartment_1"
            ]
        );
        assert_compartments_hit(&registry, 2);
        assert_store_gateway_instances_hit(&registry, 1, 2.0);
    }

    {
        let finder = no_blocks_finder();
        let mut q = BlocksStoreQuerier {
            min_t,
            max_t,
            compartments: vec![BlocksStoreCompartment::from_arcs(
                finder.clone(),
                Arc::new(MockStore::new(vec![])),
            )],
            router: None,
            dynamic_replication: Arc::new(
                mimir_storegateway::dynamic_replication::NopDynamicReplication::new(3),
            ),
            metrics: Arc::new(BlocksStoreQueryableMetrics::new(
                CompartmentsConfig::default(),
                None,
            )),
            limits: Arc::new(|_tenant_id: &str| std::time::Duration::ZERO),
            consistency: Arc::new(
                mimir_querier::blocks_consistency_checker::BlocksConsistency::new(
                    Default::default(),
                    None,
                ),
            ),
            streaming_chunks_batch_size: 0,
            query_store_after: Default::default(),
            closed: false,
            closed_atomic: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stream_readers: Arc::new(std::sync::Mutex::new(Vec::new())),
            cancel: mimir_querier::block_streaming::StreamContext::background(),
        };
        let (_, _) = q
            .label_values(
                &support::ctx(),
                "some_label",
                0,
                &[support::eq("__name__", "anything")],
            )
            .unwrap();
        assert_eq!(
            *finder.calls.lock().unwrap(),
            vec![(TENANT.to_string(), min_t, max_t)]
        );
    }
}
