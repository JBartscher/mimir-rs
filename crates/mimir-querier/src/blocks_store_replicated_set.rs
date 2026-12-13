//! Blocks store replication set: picks store-gateways for blocks through the ring.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/blocks_store_replicated_set.go

use std::collections::HashMap;
use std::sync::Arc;

use mimir_storage::hash_block_id;
use mimir_storage::tsdb_blocks::bucketindex::{Blocks, Blocks as IndexBlocks};
use mimir_storegateway::dynamic_replication::DynamicReplication;
use mimir_storegateway::gateway_ring::BlocksRead;
use mimir_storegateway::sharding_strategy::{get_shuffle_sharding_subring, ShardingLimits};
use rand::seq::SliceRandom;
use ulid::Ulid;

use crate::store_gateway_client::{BlocksStoreClient, StoreGatewayClientPool};

pub use mimir_ring::ring::replication_strategy::ReplicationSet;
use mimir_ring::ring::GetOptions;
pub use mimir_ring::ring::Ring;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadBalancingStrategy {
    NoLoadBalancing,
    RandomLoadBalancing,
}

pub const NO_LOAD_BALANCING: LoadBalancingStrategy = LoadBalancingStrategy::NoLoadBalancing;
pub const RANDOM_LOAD_BALANCING: LoadBalancingStrategy = LoadBalancingStrategy::RandomLoadBalancing;

pub trait BlocksStoreLimits: ShardingLimits + Send + Sync {
    fn max_blocks_per_store_request(&self, user_id: &str) -> usize;
}

pub type BlocksStoreClients = Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)>;

pub struct BlocksStoreReplicationSet {
    pub stores_ring: Arc<Ring>,
    pub clients_pool: Arc<StoreGatewayClientPool>,
    pub balancing_strategy: LoadBalancingStrategy,
    pub dynamic_replication: Arc<dyn DynamicReplication>,
    pub preferred_zones: Vec<String>,
    pub limits: Arc<dyn BlocksStoreLimits>,
}

impl BlocksStoreReplicationSet {
    pub fn new(
        stores_ring: Arc<Ring>,
        clients_pool: Arc<StoreGatewayClientPool>,
        balancing_strategy: LoadBalancingStrategy,
        dynamic_replication: Arc<dyn DynamicReplication>,
        preferred_zones: Vec<String>,
        limits: Arc<dyn BlocksStoreLimits>,
    ) -> Self {
        Self {
            stores_ring,
            clients_pool,
            balancing_strategy,
            dynamic_replication,
            preferred_zones,
            limits,
        }
    }

    pub fn get_clients_for(
        &self,
        user_id: &str,
        blocks: &Blocks,
        exclude: Option<&HashMap<Ulid, Vec<String>>>,
    ) -> Result<BlocksStoreClients, String> {
        let mut blocks_by_addr: HashMap<String, Vec<Ulid>> = HashMap::new();
        let mut instances: HashMap<String, mimir_proto::ringpb::InstanceDesc> = HashMap::new();
        let user_ring =
            get_shuffle_sharding_subring(&self.stores_ring, user_id, self.limits.as_ref());
        let empty_excludes = Vec::new();

        for block in blocks.iter() {
            let (eligible, replication_factor) =
                self.dynamic_replication.eligible_for_querying(block);
            let mut opts = GetOptions::default();
            if eligible {
                opts.replication_factor = replication_factor.max(0) as usize;
            }
            let set = user_ring
                .get_with_options(hash_block_id(block.id), BlocksRead, opts)
                .map_err(|err| {
                    format!(
                        "failed to get store-gateway replication set owning the block {}: {err}",
                        block.id
                    )
                })?;
            let excludes = exclude
                .and_then(|exclude| exclude.get(&block.id))
                .unwrap_or(&empty_excludes);
            let inst = get_non_excluded_instance(
                &set,
                excludes,
                self.balancing_strategy,
                &self.preferred_zones,
            )
            .ok_or_else(|| {
                format!(
                    "no store-gateway instance left after checking exclude for block {}",
                    block.id
                )
            })?;
            instances.insert(inst.addr.clone(), inst.clone());
            blocks_by_addr
                .entry(inst.addr.clone())
                .or_default()
                .push(block.id);
        }

        let max_blocks_per_client = self.limits.max_blocks_per_store_request(user_id);
        let mut clients = Vec::with_capacity(instances.len());
        for (addr, instance) in &instances {
            let client = self
                .clients_pool
                .get_client_for_instance(instance)
                .map_err(|err| {
                    format!(
                        "failed to get store-gateway client for {} {addr}: {err}",
                        instance.id
                    )
                })?;
            let block_ids = blocks_by_addr.get(addr).cloned().unwrap_or_default();
            clients.push((client, partition_blocks(&block_ids, max_blocks_per_client)));
        }
        Ok(clients)
    }
}

/// Splits blocks into consecutive partitions of at most max blocks each.
/// When max is 0 the function returns all blocks in a single partition.
pub fn partition_blocks(blocks: &[Ulid], max: usize) -> Vec<Vec<Ulid>> {
    if max == 0 {
        return vec![blocks.to_vec()];
    }
    blocks.chunks(max).map(|chunk| chunk.to_vec()).collect()
}

fn get_non_excluded_instance(
    set: &ReplicationSet,
    exclude: &[String],
    balancing_strategy: LoadBalancingStrategy,
    preferred_zones: &[String],
) -> Option<mimir_proto::ringpb::InstanceDesc> {
    let mut instances = set.instances.clone();
    if balancing_strategy == RANDOM_LOAD_BALANCING {
        instances.shuffle(&mut rand::thread_rng());
    }

    if !preferred_zones.is_empty() {
        let mut next_pos = 0;
        for idx in 0..instances.len() {
            if preferred_zones.contains(&instances[idx].zone) {
                instances.swap(next_pos, idx);
                next_pos += 1;
            }
        }
    }

    instances
        .into_iter()
        .find(|instance| !exclude.contains(&instance.addr))
}

#[allow(dead_code)]
fn _assert_index_blocks(_: &IndexBlocks) {}
