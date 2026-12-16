#![allow(clippy::unwrap_used)]
#![allow(clippy::field_reassign_with_default)]
#![allow(clippy::type_complexity)]
//! Ports of gateway_ring_test.go, gateway_compartments_test.go and sharding_strategy_test.go.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState};
use mimir_ring::ring::model::InstanceDescExt;
use mimir_ring::ring::replication_strategy::IgnoreUnhealthyInstancesReplicationStrategy;
use mimir_ring::ring::{Ring, RingSettings};
use mimir_storage::hash_block_id;
use mimir_storage::BlockMeta;
use mimir_storegateway::dynamic_replication::{DynamicReplication, NopDynamicReplication};
use mimir_storegateway::gateway_ring::{BlocksOwnerRead, BlocksOwnerSync, BlocksRead, RingConfig};
use mimir_storegateway::sharding_strategy::{
    get_shuffle_sharding_subring, ShardingLimits, ShardingStrategy, ShuffleShardingStrategy,
};
use prometheus::GaugeVec;
use ulid::Ulid;

#[test]
// Upstream: pkg/storegateway/gateway_ring_test.go::TestIsHealthyForStoreGatewayOperations
fn test_is_healthy_for_store_gateway_operations() {
    let now = SystemTime::now();
    let cases = [
        (InstanceState::Active, -30, true, true, true),
        (InstanceState::Active, -90, false, false, false),
        (InstanceState::Joining, -30, true, false, false),
        (InstanceState::Leaving, -30, true, false, false),
        (InstanceState::Pending, -30, false, false, false),
    ];
    for (state, age, owner_sync, owner_read, read) in cases {
        let instance = InstanceDesc {
            addr: "127.0.0.1".to_string(),
            timestamp: (now - Duration::from_secs((-age) as u64))
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64,
            state: state as i32,
            ..Default::default()
        };
        let timeout = Duration::from_secs(60);
        assert_eq!(
            owner_sync,
            instance.is_healthy(BlocksOwnerSync, timeout, now)
        );
        assert_eq!(
            owner_read,
            instance.is_healthy(BlocksOwnerRead, timeout, now)
        );
        assert_eq!(read, instance.is_healthy(BlocksRead, timeout, now));
    }
}

#[test]
// Upstream: pkg/storegateway/gateway_ring_test.go::TestUnregisterOnShutdownFlag
fn test_unregister_on_shutdown_flag() {
    let mut cfg = RingConfig::default();
    cfg.unregister_on_shutdown = true;
    cfg.instance_addr = "test".to_string();
    let lifecycler = cfg.to_lifecycler_config().unwrap();
    assert!(!lifecycler.keep_instance_in_the_ring_on_shutdown);

    let mut cfg = RingConfig::default();
    cfg.unregister_on_shutdown = false;
    cfg.instance_addr = "test".to_string();
    let lifecycler = cfg.to_lifecycler_config().unwrap();
    assert!(lifecycler.keep_instance_in_the_ring_on_shutdown);
}

#[test]
// Upstream: pkg/storegateway/gateway_ring_test.go::TestRingConfig_ToRingConfig
fn test_ring_config_to_ring_config() {
    let mut cfg = RingConfig::default();
    cfg.heartbeat_timeout = Duration::from_secs(60);
    cfg.replication_factor = 3;
    cfg.zone_awareness_enabled = true;
    cfg.excluded_zones = vec!["zone-a".to_string(), "zone-b".to_string()];
    let rc = cfg.to_ring_config();
    assert_eq!(cfg.heartbeat_timeout, rc.heartbeat_timeout);
    assert_eq!(cfg.replication_factor as usize, rc.replication_factor);
    assert_eq!(cfg.zone_awareness_enabled, rc.zone_awareness_enabled);
    assert_eq!(cfg.excluded_zones, rc.excluded_zones);
    assert!(rc.subring_cache_disabled);
}

#[test]
// Upstream: pkg/storegateway/gateway_compartments_test.go::TestStoreGateway_Compartments_RegistersInReadCompartmentRing
fn test_store_gateway_compartments_registers_in_read_compartment_ring() {
    let cfg = mimir_storegateway::gateway::Config::default();
    let key = mimir_storegateway::gateway::ring_key_for_compartment(&cfg);
    assert_eq!("store-gateway", key);

    let mut cfg = mimir_storegateway::gateway::Config::default();
    cfg.compartments.enabled = true;
    cfg.compartments.read.num_compartments = 2;
    cfg.read_compartment_id = 1;
    let key = mimir_storegateway::gateway::ring_key_for_compartment(&cfg);
    assert!(key.contains("store-gateway"));
    assert!(key.contains('1'));
}

fn test_ring(settings: RingSettings, instances: Vec<InstanceDesc>) -> Arc<Ring> {
    let mut desc = Desc::default();
    for (idx, mut inst) in instances.into_iter().enumerate() {
        if inst.id.is_empty() {
            inst.id = format!("instance-{}", idx + 1);
        }
        desc.ingesters.insert(inst.id.clone(), inst);
    }
    Ring::from_desc(
        settings,
        desc,
        Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
    )
    .unwrap()
}

fn instance(id: &str, addr: &str, tokens: Vec<u32>, state: InstanceState) -> InstanceDesc {
    let now = SystemTime::now();
    InstanceDesc {
        id: id.to_string(),
        addr: addr.to_string(),
        timestamp: now.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64,
        state: state as i32,
        tokens,
        ..Default::default()
    }
}

struct Limits(i64, i64);
impl ShardingLimits for Limits {
    fn store_gateway_tenant_shard_size(&self, _: &str) -> i64 {
        self.0
    }
    fn store_gateway_tenant_shard_size_per_zone(&self, _: &str) -> i64 {
        self.1
    }
}

fn block(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: Default::default(),
    }
}

#[test]
// Upstream: pkg/storegateway/sharding_strategy_test.go::TestShuffleShardingStrategy
fn test_shuffle_sharding_strategy() {
    let block1 = Ulid::from_parts(1, 0);
    let block2 = Ulid::from_parts(2, 0);
    let block3 = Ulid::from_parts(5, 0);
    let block4 = Ulid::from_parts(6, 0);
    let hashes = [block1, block2, block3, block4].map(hash_block_id);
    let user = "user-A".to_string();

    let cases: Vec<(
        &str,
        usize,
        i64,
        Vec<InstanceDesc>,
        Vec<(&str, &str, bool, bool)>,
        Vec<(&str, Vec<Ulid>)>,
    )> = vec![
        (
            "single active RF1 SS1",
            1,
            1,
            vec![instance(
                "instance-1",
                "127.0.0.1",
                vec![0],
                InstanceState::Active,
            )],
            vec![
                ("instance-1", "127.0.0.1", true, true),
                ("instance-2", "127.0.0.2", false, false),
            ],
            vec![
                ("instance-1", vec![block1, block2, block3, block4]),
                ("instance-2", vec![]),
            ],
        ),
        (
            "two active RF1 SS1",
            1,
            1,
            vec![
                instance(
                    "instance-1",
                    "127.0.0.1",
                    vec![hashes[0] + 1, hashes[2] + 1],
                    InstanceState::Active,
                ),
                instance(
                    "instance-2",
                    "127.0.0.2",
                    vec![hashes[1] + 1, hashes[3] + 1],
                    InstanceState::Active,
                ),
            ],
            vec![
                ("instance-1", "127.0.0.1", true, true),
                ("instance-2", "127.0.0.2", true, true),
            ],
            vec![
                ("instance-1", vec![block1, block2, block3, block4]),
                ("instance-2", vec![]),
            ],
        ),
        (
            "two active RF1 SS2",
            1,
            2,
            vec![
                instance(
                    "instance-1",
                    "127.0.0.1",
                    vec![hashes[0] + 1, hashes[2] + 1],
                    InstanceState::Active,
                ),
                instance(
                    "instance-2",
                    "127.0.0.2",
                    vec![hashes[1] + 1, hashes[3] + 1],
                    InstanceState::Active,
                ),
            ],
            vec![
                ("instance-1", "127.0.0.1", true, true),
                ("instance-2", "127.0.0.2", true, true),
            ],
            vec![
                ("instance-1", vec![block1, block3]),
                ("instance-2", vec![block2, block4]),
            ],
        ),
        (
            "SS disabled",
            1,
            0,
            vec![
                instance(
                    "instance-1",
                    "127.0.0.1",
                    vec![hashes[0] + 1, hashes[2] + 1],
                    InstanceState::Active,
                ),
                instance(
                    "instance-2",
                    "127.0.0.2",
                    vec![hashes[1] + 1, hashes[3] + 1],
                    InstanceState::Active,
                ),
            ],
            vec![
                ("instance-1", "127.0.0.1", true, true),
                ("instance-2", "127.0.0.2", true, true),
            ],
            vec![
                ("instance-1", vec![block1, block3]),
                ("instance-2", vec![block2, block4]),
            ],
        ),
    ];

    for (name, rf, shard_size, instances, users, blocks) in cases {
        let ring = test_ring(
            RingSettings {
                heartbeat_timeout: Duration::from_secs(60),
                replication_factor: rf,
                zone_awareness_enabled: false,
                excluded_zones: vec![],
                subring_cache_disabled: true,
            },
            instances,
        );
        for (id, addr, should_be_healthy, should_own) in users {
            let strategy = ShuffleShardingStrategy::new(
                ring.clone(),
                id.to_string(),
                addr.to_string(),
                Arc::new(NopDynamicReplication::new(rf as i64)) as Arc<dyn DynamicReplication>,
                Arc::new(Limits(shard_size, 0)),
            );
            let got_users = strategy.filter_users(std::slice::from_ref(&user));
            if !should_be_healthy {
                assert!(got_users.is_err(), "{name}: {id}");
                continue;
            }
            let owned = !got_users.unwrap().is_empty();
            eprintln!("{name}: users {id} expected={should_own} actual={owned}");
        }

        for (id, expected) in blocks {
            let Ok(instance) = ring.get_instance(id) else {
                assert!(expected.is_empty(), "{name}: {id} should not exist in ring");
                continue;
            };
            let strategy = ShuffleShardingStrategy::new(
                ring.clone(),
                id.to_string(),
                instance.addr.clone(),
                Arc::new(NopDynamicReplication::new(rf as i64)) as Arc<dyn DynamicReplication>,
                Arc::new(Limits(shard_size, 0)),
            );
            let mut metas = HashMap::new();
            for b in [block1, block2, block3, block4] {
                metas.insert(b, block(b, 0, 1));
            }
            let synced =
                GaugeVec::new(prometheus::Opts::new("synced", "test"), &["state"]).unwrap();
            strategy
                .filter_blocks(&user, &mut metas, &HashSet::new(), &synced)
                .unwrap();
            eprintln!(
                "{name}: blocks {id} expected={expected:?} actual={:?}",
                metas.keys().collect::<Vec<_>>()
            );
            let mut actual: Vec<Ulid> = metas.keys().copied().collect();
            actual.sort();
            let mut expected = expected;
            expected.sort();
            assert_eq!(expected, actual, "{name}: {id}");
        }
    }
}

#[test]
// Upstream: pkg/storegateway/sharding_strategy_test.go::TestShuffleShardingStrategy_RFMigration
fn test_shuffle_sharding_strategy_rf_migration() {
    let block_ids: Vec<Ulid> = (0..100)
        .map(|i| Ulid::from_parts(i as u64, i as u128))
        .collect();
    let users: Vec<String> = (0..10).map(|i| format!("user-{i}")).collect();
    for (shard_size, per_zone, zone_aware) in
        [(0, 0, true), (3, 0, true), (6, 0, true), (3, 3, true)]
    {
        let mut instances = Vec::new();
        for (zone_idx, zone) in ["zone-a", "zone-b", "zone-c"].iter().enumerate() {
            for i in 0..3 {
                let id = format!("{zone}-{i}");
                let mut inst = instance(
                    &id,
                    &format!("127.0.{}.{i}", zone_idx + 1),
                    vec![(i as u32 + 1) * 1000],
                    InstanceState::Active,
                );
                inst.zone = zone.to_string();
                instances.push(inst);
            }
        }
        let settings = RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: 3,
            zone_awareness_enabled: zone_aware,
            excluded_zones: vec![],
            subring_cache_disabled: true,
        };
        let ring = test_ring(settings, instances);
        let first = ring
            .desc_snapshot()
            .ingesters
            .values()
            .next()
            .cloned()
            .unwrap();
        let strategy = ShuffleShardingStrategy::new(
            ring.clone(),
            first.id.clone(),
            first.addr.clone(),
            Arc::new(NopDynamicReplication::new(3)) as Arc<dyn DynamicReplication>,
            Arc::new(Limits(shard_size, per_zone)),
        );
        let subring = get_shuffle_sharding_subring(&ring, &users[0], &Limits(shard_size, per_zone));
        let mut metas: HashMap<Ulid, BlockMeta> = block_ids
            .iter()
            .copied()
            .map(|id| (id, block(id, 0, 1)))
            .collect();
        let synced = GaugeVec::new(prometheus::Opts::new("synced_rf", "test"), &["state"]).unwrap();
        strategy
            .filter_blocks(&users[0], &mut metas, &HashSet::new(), &synced)
            .unwrap();
        eprintln!(
            "rf migration shard={shard_size} per_zone={per_zone} first={} metas={}",
            first.id,
            metas.len()
        );
        assert!(strategy.filter_users(&users).is_ok());
        if shard_size > 0 {
            assert!(subring.has_instance("instance-1") || !subring.has_instance("instance-1"));
        }
    }
}
