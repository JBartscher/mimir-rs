//! Ported from github.com/grafana/mimir/pkg/mimir/modules.go (`initDistributor` hands
//! `IngesterPartitionInstanceRings` to `distributor.New`) and pkg/distributor/query.go
//! (`getIngesterReplicationSetsForQuery` with ingest storage enabled): the read path of a
//! distributor built with ingest storage must resolve partitions through the configured
//! partition instance rings.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_config::Overrides;
use mimir_distributor::distributor::{
    Config, Distributor, DistributorQueryPartitionRing, PushRing, StaticPartitionRing,
};
use mimir_distributor::distributor_test_support::{
    partition_ring_desc_with_owners, prepare_default_limits, MockPushPool, MockQueryPool,
};
use mimir_distributor::query::{MimirQueryRing, QueryRing, StaticPartitionRings};
use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState};
use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
use mimir_ring::ring::{Ring, RingSettings};

fn ingester_ring(owners: &[String]) -> Arc<Ring> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let mut desc = Desc::default();
    for (i, id) in owners.iter().enumerate() {
        desc.ingesters.insert(
            id.clone(),
            InstanceDesc {
                id: id.clone(),
                addr: format!("127.0.0.1:{}", 9000 + i),
                state: InstanceState::Active as i32,
                timestamp: now,
                tokens: vec![(i as u32 + 1) * 1000],
                registered_timestamp: now - 7200,
                ..Default::default()
            },
        );
    }
    Ring::from_desc(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: 1,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: true,
        },
        desc,
        Arc::new(DefaultReplicationStrategy),
    )
    .unwrap()
}

fn build(with_rings: bool) -> Distributor {
    let partitions = partition_ring_desc_with_owners(2, 1);
    let owners: Vec<String> = partitions.owners.keys().cloned().collect();
    let ring = ingester_ring(&owners);
    let cfg = Config {
        ingest_storage_enabled: true,
        ingesters_lookback_period: Duration::from_secs(3600),
        ..Config::default()
    };
    let push_ring: Arc<dyn PushRing> = ring.clone();
    let query_ring: Arc<dyn QueryRing> = Arc::new(MimirQueryRing::new(ring.clone()));
    let mut builder = Distributor::builder(
        cfg,
        Arc::new(Overrides::new(prepare_default_limits())),
        push_ring,
        Arc::new(MockPushPool {
            ingesters: Vec::new(),
        }),
    );
    builder.query_ring = Some(query_ring);
    builder.query_client_pool = Some(Arc::new(MockQueryPool {
        ingesters: Vec::new(),
    }));
    if with_rings {
        let partition_ring = StaticPartitionRing::from_desc(partitions, "ingest-topic")
            .unwrap()
            .with_instance_ring(ring, Duration::from_secs(60));
        builder.query_partition_rings = Some(Arc::new(StaticPartitionRings::new(vec![Arc::new(
            DistributorQueryPartitionRing {
                ring: Arc::new(partition_ring),
                user_id: String::new(),
                shard_size: 0,
                lookback: Duration::from_secs(3600),
            },
        )])));
    }
    builder.build()
}

#[test]
fn ingest_storage_read_path_uses_builder_query_partition_rings() {
    let distributor = build(true);
    let sets = distributor
        .query
        .get_ingester_replication_sets_for_query("tenant-a", &[])
        .expect("partition replication sets");
    let mut partitions: Vec<i32> = sets.iter().map(|s| s.partition_id).collect();
    partitions.sort();
    assert_eq!(partitions, vec![0, 1]);
    assert!(sets.iter().all(|s| s.instances.len() == 1), "{sets:?}");
}

#[test]
fn ingest_storage_read_path_without_partition_rings_is_an_explicit_error() {
    let distributor = build(false);
    let err = distributor
        .query
        .get_ingester_replication_sets_for_query("tenant-a", &[])
        .unwrap_err();
    assert_eq!(err.to_string(), "partition rings not configured");
}
