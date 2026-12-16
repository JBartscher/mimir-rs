#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/blocks_store_replicated_set.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_proto::ringpb::{Desc, InstanceState};
use mimir_querier::blocks_store_replicated_set::{
    partition_blocks, BlocksStoreLimits, BlocksStoreReplicationSet, LoadBalancingStrategy,
    NO_LOAD_BALANCING, RANDOM_LOAD_BALANCING,
};
use mimir_querier::store_gateway_client::{
    new_ring_service_discovery, new_store_gateway_client_pool, StoreGatewayClientConfig,
};
use mimir_ring::ring::model::DescExt;
use mimir_ring::ring::replication_strategy::IgnoreUnhealthyInstancesReplicationStrategy;
use mimir_ring::ring::{Ring, RingSettings};
use mimir_storage::hash_block_id;
use mimir_storage::tsdb_blocks::bucketindex::{Block, Blocks};
use mimir_storegateway::dynamic_replication::NopDynamicReplication;
use mimir_storegateway::sharding_strategy::ShardingLimits;
use ulid::Ulid;

struct TestLimits {
    shard_size: i64,
    max_blocks_per_store_request: usize,
}

impl ShardingLimits for TestLimits {
    fn store_gateway_tenant_shard_size(&self, _user_id: &str) -> i64 {
        self.shard_size
    }
    fn store_gateway_tenant_shard_size_per_zone(&self, _user_id: &str) -> i64 {
        0
    }
}

fn block(id: Ulid) -> Block {
    let max_t = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    Block {
        id,
        min_time: max_t - 5 * 3600 * 1000,
        max_time: max_t - 3 * 3600 * 1000,
        ..Block::default()
    }
}

fn make_ring(
    instances: &[(&str, &str, &str, u32, InstanceState)],
    replication_factor: usize,
) -> Arc<Ring> {
    let mut desc = Desc::default();
    let registered_at = Some(SystemTime::now());
    for &(id, addr, zone, token, state) in instances {
        desc.add_ingester(
            id,
            addr,
            zone,
            vec![token],
            state,
            registered_at,
            false,
            None,
            HashMap::new(),
        );
    }
    Ring::from_desc(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: false,
        },
        desc,
        Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
    )
    .unwrap()
}

fn replication_set(
    ring: Arc<Ring>,
    shard_size: i64,
    max_blocks_per_store_request: usize,
    balancing: LoadBalancingStrategy,
    preferred_zones: Vec<String>,
) -> BlocksStoreReplicationSet {
    let registry = prometheus::Registry::new();
    let pool = Arc::new(new_store_gateway_client_pool(
        new_ring_service_discovery(Arc::clone(&ring)),
        StoreGatewayClientConfig::default(),
        None,
        Some(&registry),
    ));
    BlocksStoreReplicationSet::new(
        Arc::clone(&ring),
        pool,
        balancing,
        Arc::new(NopDynamicReplication::new(ring.replication_factor() as i64)),
        preferred_zones,
        Arc::new(TestLimits {
            shard_size,
            max_blocks_per_store_request,
        }),
    )
}

fn client_addrs(
    clients: &[(
        Arc<dyn mimir_querier::store_gateway_client::BlocksStoreClient>,
        Vec<Vec<Ulid>>,
    )],
) -> HashMap<String, Vec<Vec<Ulid>>> {
    clients
        .iter()
        .map(|(client, partitions)| (client.remote_address(), partitions.clone()))
        .collect()
}

impl BlocksStoreLimits for TestLimits {
    fn max_blocks_per_store_request(&self, _user_id: &str) -> usize {
        self.max_blocks_per_store_request
    }
}

struct GetClientsCase {
    name: &'static str,
    shard_size: i64,
    replication_factor: usize,
    max_blocks_per_store_request: usize,
    instances: Vec<(&'static str, &'static str, u32, InstanceState)>,
    query: Vec<Block>,
    exclude: HashMap<Ulid, Vec<String>>,
    expected: Result<Vec<(&'static str, Vec<Vec<Ulid>>)>, String>,
}

fn excludes(entries: &[(Ulid, &[&str])]) -> HashMap<Ulid, Vec<String>> {
    entries
        .iter()
        .map(|(id, addrs)| (*id, addrs.iter().map(|addr| (*addr).to_string()).collect()))
        .collect()
}

fn run_get_clients_cases(cases: Vec<GetClientsCase>) {
    for case in cases {
        let ring = make_ring(
            &case
                .instances
                .iter()
                .map(|&(id, addr, token, state)| (id, addr, "", token, state))
                .collect::<Vec<_>>(),
            case.replication_factor,
        );
        let set = replication_set(
            ring,
            case.shard_size,
            case.max_blocks_per_store_request,
            NO_LOAD_BALANCING,
            Vec::new(),
        );
        let result = set.get_clients_for("user-A", &Blocks(case.query), Some(&case.exclude));
        match (case.expected, result) {
            (Err(expected), Err(actual)) => assert_eq!(actual, expected, "{}", case.name),
            (Ok(expected), Ok(clients)) => {
                let expected_map: HashMap<String, Vec<Vec<Ulid>>> = expected
                    .into_iter()
                    .map(|(addr, partitions)| (addr.to_string(), partitions))
                    .collect();
                let actual_map = client_addrs(&clients);
                assert_eq!(actual_map, expected_map, "{}", case.name);
            }
            (Ok(_), Err(err)) => panic!("{}: unexpected error: {err}", case.name),
            (Err(_), Ok(clients)) => panic!(
                "{}: expected error, got clients for {:?}",
                case.name,
                client_addrs(&clients).keys().collect::<Vec<_>>()
            ),
        }
    }
}

fn instance(addr: &'static str, token: u32) -> (&'static str, &'static str, u32, InstanceState) {
    (addr, addr, token, InstanceState::Active)
}

fn exclude(id: Ulid, addrs: &[&str]) -> HashMap<Ulid, Vec<String>> {
    excludes(&[(id, addrs)])
}

// Upstream: pkg/querier/blocks_store_replicated_set_test.go::TestBlocksStoreReplicationSet_GetClientsFor
#[tokio::test]
async fn test_blocks_store_replication_set_get_clients_for() {
    let id1 = Ulid::from_parts(1, 0);
    let id2 = Ulid::from_parts(2, 0);
    let id3 = Ulid::from_parts(5, 0);
    let id4 = Ulid::from_parts(6, 0);
    let h1 = hash_block_id(id1);
    let h2 = hash_block_id(id2);
    let h3 = hash_block_id(id3);
    let h4 = hash_block_id(id4);
    let b1 = block(id1);
    let b2 = block(id2);
    let b3 = block(id3);
    let b4 = block(id4);
    let one = |addr: &'static str, token: u32| vec![instance(addr, token)];
    let four = || {
        vec![
            instance("127.0.0.1", h1 + 1),
            instance("127.0.0.2", h2 + 1),
            instance("127.0.0.3", h3 + 1),
            instance("127.0.0.4", h4 + 1),
        ]
    };
    let cases = vec![
        GetClientsCase {
            name: "shard size 0, single instance in the ring with RF = 1",
            shard_size: 0, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: one("127.0.0.1", h1 + 1), query: vec![b1.clone(), b2.clone()],
            exclude: HashMap::new(), expected: Ok(vec![("127.0.0.1", vec![vec![id1, id2]])]),
        },
        GetClientsCase {
            name: "shard size 0, single instance in the ring with RF = 1 but excluded",
            shard_size: 0, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: one("127.0.0.1", h1 + 1), query: vec![b1.clone(), b2.clone()],
            exclude: exclude(id1, &["127.0.0.1"]),
            expected: Err(format!("no store-gateway instance left after checking exclude for block {id1}")),
        },
        GetClientsCase {
            name: "shard size 0, single instance in the ring with RF = 1 but excluded for non queried block",
            shard_size: 0, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: one("127.0.0.1", h1 + 1), query: vec![b1.clone(), b2.clone()],
            exclude: exclude(id3, &["127.0.0.1"]),
            expected: Ok(vec![("127.0.0.1", vec![vec![id1, id2]])]),
        },
        GetClientsCase {
            name: "shard size 0, single instance in the ring with RF = 2",
            shard_size: 0, replication_factor: 2, max_blocks_per_store_request: 0,
            instances: one("127.0.0.1", h1 + 1), query: vec![b1.clone(), b2.clone()],
            exclude: HashMap::new(), expected: Ok(vec![("127.0.0.1", vec![vec![id1, id2]])]),
        },
        GetClientsCase {
            name: "shard size 0, multiple instances in the ring with each requested block belonging to a different store-gateway and RF = 1",
            shard_size: 0, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b3.clone(), b4.clone()], exclude: HashMap::new(),
            expected: Ok(vec![("127.0.0.1", vec![vec![id1]]), ("127.0.0.3", vec![vec![id3]]), ("127.0.0.4", vec![vec![id4]])]),
        },
        GetClientsCase {
            name: "shard size 0, multiple instances in the ring with each requested block belonging to a different store-gateway and RF = 1 but excluded",
            shard_size: 0, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b3.clone(), b4.clone()],
            exclude: exclude(id3, &["127.0.0.3"]),
            expected: Err(format!("no store-gateway instance left after checking exclude for block {id3}")),
        },
        GetClientsCase {
            name: "shard size 0, multiple instances in the ring with each requested block belonging to a different store-gateway and RF = 2",
            shard_size: 0, replication_factor: 2, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b3.clone(), b4.clone()], exclude: HashMap::new(),
            expected: Ok(vec![("127.0.0.1", vec![vec![id1]]), ("127.0.0.3", vec![vec![id3]]), ("127.0.0.4", vec![vec![id4]])]),
        },
        GetClientsCase {
            name: "shard size 0, multiple instances in the ring with multiple requested blocks belonging to the same store-gateway and RF = 2",
            shard_size: 0, replication_factor: 2, max_blocks_per_store_request: 0,
            instances: vec![instance("127.0.0.1", h1 + 1), instance("127.0.0.2", h3 + 1)],
            query: vec![b1.clone(), b2.clone(), b3.clone(), b4.clone()], exclude: HashMap::new(),
            expected: Ok(vec![("127.0.0.1", vec![vec![id1, id4]]), ("127.0.0.2", vec![vec![id2, id3]])]),
        },
        GetClientsCase {
            name: "shard size 0, multiple instances in the ring with each requested block belonging to a different store-gateway and RF = 2 and some blocks excluded but with replacement available",
            shard_size: 0, replication_factor: 2, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b3.clone(), b4.clone()],
            exclude: excludes(&[(id3, &["127.0.0.3"]), (id1, &["127.0.0.1"])]),
            expected: Ok(vec![("127.0.0.2", vec![vec![id1]]), ("127.0.0.4", vec![vec![id3, id4]])]),
        },
        GetClientsCase {
            name: "shard size 0, multiple instances in the ring are JOINING, the requested block + its replicas only belongs to JOINING instances",
            shard_size: 0, replication_factor: 2, max_blocks_per_store_request: 0,
            instances: vec![
                ("127.0.0.1", "127.0.0.1", h1 + 1, InstanceState::Joining),
                ("127.0.0.2", "127.0.0.2", h2 + 1, InstanceState::Joining),
                ("127.0.0.3", "127.0.0.3", h3 + 1, InstanceState::Joining),
                instance("127.0.0.4", h4 + 1),
            ],
            query: vec![b1.clone()], exclude: HashMap::new(),
            expected: Ok(vec![("127.0.0.4", vec![vec![id1]])]),
        },
        GetClientsCase {
            name: "shard size 1, single instance in the ring with RF = 1",
            shard_size: 1, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: one("127.0.0.1", h1 + 1), query: vec![b1.clone(), b2.clone()],
            exclude: HashMap::new(), expected: Ok(vec![("127.0.0.1", vec![vec![id1, id2]])]),
        },
        GetClientsCase {
            name: "shard size 1, single instance in the ring with RF = 1, but store-gateway excluded",
            shard_size: 1, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: one("127.0.0.1", h1 + 1), query: vec![b1.clone(), b2.clone()],
            exclude: exclude(id1, &["127.0.0.1"]),
            expected: Err(format!("no store-gateway instance left after checking exclude for block {id1}")),
        },
        GetClientsCase {
            name: "shard size 2, single instance in the ring with RF = 2",
            shard_size: 2, replication_factor: 2, max_blocks_per_store_request: 0,
            instances: one("127.0.0.1", h1 + 1), query: vec![b1.clone(), b2.clone()],
            exclude: HashMap::new(), expected: Ok(vec![("127.0.0.1", vec![vec![id1, id2]])]),
        },
        GetClientsCase {
            name: "shard size 1, multiple instances in the ring with RF = 1",
            shard_size: 1, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b2.clone(), b4.clone()], exclude: HashMap::new(),
            expected: Ok(vec![("127.0.0.1", vec![vec![id1, id2, id4]])]),
        },
        GetClientsCase {
            name: "shard size 2, shuffle sharding, multiple instances in the ring with RF = 1",
            shard_size: 2, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b2.clone(), b4.clone()], exclude: HashMap::new(),
            expected: Ok(vec![("127.0.0.1", vec![vec![id1, id4]]), ("127.0.0.3", vec![vec![id2]])]),
        },
        GetClientsCase {
            name: "shard size 4, multiple instances in the ring with RF = 1",
            shard_size: 4, replication_factor: 1, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b2.clone(), b4.clone()], exclude: HashMap::new(),
            expected: Ok(vec![("127.0.0.1", vec![vec![id1]]), ("127.0.0.2", vec![vec![id2]]), ("127.0.0.4", vec![vec![id4]])]),
        },
        GetClientsCase {
            name: "shard size 2, multiple instances in the ring with RF = 2, with excluded blocks but some replacement available",
            shard_size: 2, replication_factor: 2, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b2.clone()],
            exclude: excludes(&[(id1, &["127.0.0.1"]), (id2, &["127.0.0.1"])]),
            expected: Ok(vec![("127.0.0.3", vec![vec![id1, id2]])]),
        },
        GetClientsCase {
            name: "shard size 2, multiple instances in the ring with RF = 2, SS = 2 with excluded blocks and no replacement available",
            shard_size: 2, replication_factor: 2, max_blocks_per_store_request: 0,
            instances: four(), query: vec![b1.clone(), b2.clone()],
            exclude: excludes(&[(id1, &["127.0.0.1", "127.0.0.3"]), (id2, &["127.0.0.1"])]),
            expected: Err(format!("no store-gateway instance left after checking exclude for block {id1}")),
        },
        GetClientsCase {
            name: "max blocks per store request splits a single store-gateway's blocks into partitions",
            shard_size: 0, replication_factor: 1, max_blocks_per_store_request: 2,
            instances: one("127.0.0.1", h1 + 1), query: vec![b1.clone(), b2.clone(), b3.clone(), b4.clone()],
            exclude: HashMap::new(),
            expected: Ok(vec![("127.0.0.1", vec![vec![id1, id2], vec![id3, id4]])]),
        },
    ];
    run_get_clients_cases(cases);
}

// Upstream: pkg/querier/blocks_store_replicated_set_test.go::TestBlocksStoreReplicationSet_GetClientsFor_ShouldSupportRandomLoadBalancingStrategy
#[tokio::test]
async fn test_blocks_store_replication_set_get_clients_for_should_support_random_load_balancing_strategy(
) {
    const RUNS: usize = 1000;
    let id1 = Ulid::from_parts(1, 0);
    let block1 = block(id1);
    let base_instances = [
        (
            "instance-1",
            "127.0.0.1",
            "zone-1",
            1,
            InstanceState::Active,
        ),
        (
            "instance-2",
            "127.0.0.2",
            "zone-2",
            2,
            InstanceState::Active,
        ),
        (
            "instance-3",
            "127.0.0.3",
            "zone-3",
            3,
            InstanceState::Active,
        ),
    ];
    let make_set = |preferred_zones: Vec<&str>| {
        let ring = make_ring(&base_instances, 3);
        replication_set(
            ring,
            0,
            0,
            RANDOM_LOAD_BALANCING,
            preferred_zones.into_iter().map(str::to_string).collect(),
        )
    };
    let query = Blocks(vec![block1.clone()]);

    let set = make_set(vec![]);
    let mut distribution: HashMap<String, usize> = HashMap::new();
    for _ in 0..RUNS {
        let clients = set.get_clients_for("user-A", &query, None).unwrap();
        assert_eq!(clients.len(), 1);
        for addr in client_addrs(&clients).into_keys() {
            *distribution.entry(addr).or_default() += 1;
        }
    }
    assert_eq!(distribution.len(), 3);
    for count in distribution.values() {
        assert!(
            *count as f64 > (RUNS as f64 / 3.0) * 0.8,
            "distribution: {distribution:?}"
        );
    }

    let set = make_set(vec!["zone-1"]);
    for _ in 0..RUNS {
        let clients = set.get_clients_for("user-A", &query, None).unwrap();
        assert_eq!(clients.len(), 1);
        assert_eq!(clients[0].0.remote_zone(), "zone-1");
    }
    let mut distribution: HashMap<String, usize> = HashMap::new();
    let excluded = excludes(&[(id1, &["127.0.0.1"])]);
    for _ in 0..RUNS {
        let clients = set
            .get_clients_for("user-A", &query, Some(&excluded))
            .unwrap();
        assert_eq!(clients.len(), 1);
        for addr in client_addrs(&clients).into_keys() {
            *distribution.entry(addr).or_default() += 1;
        }
    }
    assert_eq!(distribution.len(), 2);
    for count in distribution.values() {
        assert!(
            *count as f64 > (RUNS as f64 / 2.0) * 0.8,
            "distribution: {distribution:?}"
        );
    }

    let set = make_set(vec!["zone-1", "zone-2"]);
    let mut zone_distribution: HashMap<String, usize> = HashMap::new();
    for _ in 0..RUNS {
        let clients = set.get_clients_for("user-A", &query, None).unwrap();
        assert_eq!(clients.len(), 1);
        let zone = clients[0].0.remote_zone();
        assert!(
            zone == "zone-1" || zone == "zone-2",
            "unexpected zone: {zone}"
        );
        *zone_distribution.entry(zone).or_default() += 1;
    }
    assert_eq!(zone_distribution.len(), 2);
    assert!(!zone_distribution.contains_key("zone-3"));
    let zone1 = zone_distribution["zone-1"] as f64;
    let zone2 = zone_distribution["zone-2"] as f64;
    assert!(zone1 > 0.0 && zone2 > 0.0);
    let ratio = zone1 / zone2;
    assert!(
        ratio > 0.5 && ratio < 2.0,
        "zone distribution: {zone_distribution:?}"
    );

    for _ in 0..RUNS {
        let clients = set
            .get_clients_for("user-A", &query, Some(&excludes(&[(id1, &["127.0.0.1"])])))
            .unwrap();
        assert_eq!(clients.len(), 1);
        assert_eq!(clients[0].0.remote_zone(), "zone-2");
    }
    for _ in 0..RUNS {
        let clients = set
            .get_clients_for(
                "user-A",
                &query,
                Some(&excludes(&[(id1, &["127.0.0.1", "127.0.0.2"])])),
            )
            .unwrap();
        assert_eq!(clients.len(), 1);
        assert_eq!(clients[0].0.remote_zone(), "zone-3");
    }
}

// Upstream: pkg/querier/blocks_store_replicated_set_test.go::TestBlocksStoreReplicationSet_GetClientsFor_BufferReuseSafety
#[tokio::test]
async fn test_blocks_store_replication_set_get_clients_for_buffer_reuse_safety() {
    let id1 = Ulid::from_parts(1, 0);
    let id2 = Ulid::from_parts(2, 0);
    let id3 = Ulid::from_parts(5, 0);
    let id4 = Ulid::from_parts(6, 0);
    let blocks = Blocks(vec![block(id1), block(id2), block(id3), block(id4)]);
    let ring = make_ring(
        &[
            (
                "instance-1",
                "127.0.0.1",
                "zone-a",
                hash_block_id(id1) + 1,
                InstanceState::Active,
            ),
            (
                "instance-2",
                "127.0.0.2",
                "zone-b",
                hash_block_id(id2) + 1,
                InstanceState::Active,
            ),
            (
                "instance-3",
                "127.0.0.3",
                "zone-c",
                hash_block_id(id3) + 1,
                InstanceState::Active,
            ),
            (
                "instance-4",
                "127.0.0.4",
                "zone-d",
                hash_block_id(id4) + 1,
                InstanceState::Active,
            ),
        ],
        1,
    );
    let set = replication_set(ring, 0, 0, NO_LOAD_BALANCING, Vec::new());
    let clients = set.get_clients_for("user-A", &blocks, None).unwrap();
    assert_eq!(clients.len(), 4);
    let expected_zones = HashMap::from([
        ("127.0.0.1", "zone-a"),
        ("127.0.0.2", "zone-b"),
        ("127.0.0.3", "zone-c"),
        ("127.0.0.4", "zone-d"),
    ]);
    for (client, _) in &clients {
        assert_eq!(
            expected_zones[client.remote_address().as_str()],
            client.remote_zone()
        );
    }
    let expected = HashMap::from([
        ("127.0.0.1".to_string(), vec![vec![id1]]),
        ("127.0.0.2".to_string(), vec![vec![id2]]),
        ("127.0.0.3".to_string(), vec![vec![id3]]),
        ("127.0.0.4".to_string(), vec![vec![id4]]),
    ]);
    assert_eq!(client_addrs(&clients), expected);
}

// Upstream: pkg/querier/blocks_store_replicated_set_test.go::TestPartitionBlocks
#[test]
fn test_partition_blocks() {
    let id1 = Ulid::from_parts(1, 0);
    let id2 = Ulid::from_parts(2, 0);
    let id3 = Ulid::from_parts(3, 0);
    let id4 = Ulid::from_parts(4, 0);
    let id5 = Ulid::from_parts(5, 0);
    let cases = [
        (
            "disabled keeps input order in a single partition",
            vec![id3, id1, id2],
            0,
            vec![vec![id3, id1, id2]],
        ),
        (
            "exactly max stays in one partition",
            vec![id1, id2, id3],
            3,
            vec![vec![id1, id2, id3]],
        ),
        (
            "one over max splits into two",
            vec![id1, id2, id3, id4],
            3,
            vec![vec![id1, id2, id3], vec![id4]],
        ),
        (
            "splits into multiple partitions of max size",
            vec![id1, id2, id3, id4, id5],
            2,
            vec![vec![id1, id2], vec![id3, id4], vec![id5]],
        ),
    ];
    for (name, blocks, max, expected) in cases {
        assert_eq!(partition_blocks(&blocks, max), expected, "{name}");
    }
}
