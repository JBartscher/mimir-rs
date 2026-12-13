//! Ported from github.com/grafana/mimir/pkg/storegateway/sharding_strategy.go

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use mimir_storage::tsdb_blocks::block::fetcher::MetaFetcherError;

use mimir_ring::ring::replication_strategy::{Operation, ReplicationSet};
use mimir_ring::ring::{Ring, RingError};
use mimir_storage::hash_block_id;
use mimir_storage::BlockMeta;
use prometheus::GaugeVec;
use tracing::warn;
use ulid::Ulid;

use crate::dynamic_replication::DynamicReplication;
use crate::gateway_ring::{BlocksOwnerRead, BlocksOwnerSync};

pub const SHARD_EXCLUDED_META: &str = "shard-excluded";
pub const ERR_STORE_GATEWAY_UNHEALTHY: &str = "store-gateway is unhealthy in the ring";

pub trait ShardingLimits: Send + Sync {
    fn store_gateway_tenant_shard_size(&self, user_id: &str) -> i64;
    fn store_gateway_tenant_shard_size_per_zone(&self, user_id: &str) -> i64;
}

impl<F> ShardingLimits for F
where
    F: Fn(&str) -> i64 + Send + Sync,
{
    fn store_gateway_tenant_shard_size(&self, user_id: &str) -> i64 {
        self(user_id)
    }

    fn store_gateway_tenant_shard_size_per_zone(&self, _user_id: &str) -> i64 {
        0
    }
}

pub trait ShardingStrategy: Send + Sync {
    fn filter_users(&self, user_ids: &[String]) -> Result<Vec<String>, String>;
    fn filter_blocks(
        &self,
        user_id: &str,
        metas: &mut HashMap<Ulid, BlockMeta>,
        loaded: &HashSet<Ulid>,
        synced: &GaugeVec,
    ) -> Result<(), String>;
}

#[derive(Clone)]
pub struct ShuffleShardingStrategy {
    ring: Arc<Ring>,
    instance_id: String,
    instance_addr: String,
    dynamic_replication: Arc<dyn DynamicReplication>,
    limits: Arc<dyn ShardingLimits>,
}

impl ShuffleShardingStrategy {
    pub fn new(
        ring: Arc<Ring>,
        instance_id: String,
        instance_addr: String,
        dynamic_replication: Arc<dyn DynamicReplication>,
        limits: Arc<dyn ShardingLimits>,
    ) -> Self {
        Self {
            ring,
            instance_id,
            instance_addr,
            dynamic_replication,
            limits,
        }
    }
}

fn ring_contains(set: &Result<ReplicationSet, RingError>, addr: &str) -> bool {
    matches!(set, Ok(set) if set.includes(addr))
}

impl ShardingStrategy for ShuffleShardingStrategy {
    fn filter_users(&self, user_ids: &[String]) -> Result<Vec<String>, String> {
        let healthy = self
            .ring
            .get_all_healthy(BlocksOwnerSync)
            .map_err(|e| e.to_string())?;
        if !healthy.includes(&self.instance_addr) {
            return Err(ERR_STORE_GATEWAY_UNHEALTHY.to_string());
        }

        let mut filtered = Vec::new();
        for user_id in user_ids {
            let subring = get_shuffle_sharding_subring(&self.ring, user_id, self.limits.as_ref());
            if subring.has_instance(&self.instance_id) {
                filtered.push(user_id.clone());
            }
        }
        Ok(filtered)
    }

    fn filter_blocks(
        &self,
        user_id: &str,
        metas: &mut HashMap<Ulid, BlockMeta>,
        loaded: &HashSet<Ulid>,
        synced: &GaugeVec,
    ) -> Result<(), String> {
        let healthy = self.ring.get_all_healthy(BlocksOwnerSync);
        if !ring_contains(&healthy, &self.instance_addr) {
            let err = healthy.err().map(|e| e.to_string());
            let ids: Vec<Ulid> = metas.keys().copied().collect();
            for block_id in ids {
                if loaded.contains(&block_id) {
                    warn!(block = %block_id, err = ?err, "store-gateway is unhealthy in the ring but block is kept because was previously loaded");
                } else {
                    warn!(block = %block_id, err = ?err, "store-gateway is unhealthy in the ring and block has been excluded because was not previously loaded");
                    synced.with_label_values(&[SHARD_EXCLUDED_META]).inc();
                    metas.remove(&block_id);
                }
            }
            return Ok(());
        }

        let subring = get_shuffle_sharding_subring(&self.ring, user_id, self.limits.as_ref());
        let ids: Vec<Ulid> = metas.keys().copied().collect();
        for block_id in ids {
            let key = hash_block_id(block_id);
            let (eligible, replication_factor) = match metas.get(&block_id) {
                Some(meta) => self.dynamic_replication.eligible_for_sync(meta),
                None => continue,
            };
            let opts = if eligible {
                mimir_ring::ring::GetOptions {
                    replication_factor: replication_factor.max(0) as usize,
                }
            } else {
                mimir_ring::ring::GetOptions::default()
            };

            match subring.get_with_options(key, BlocksOwnerSync, opts) {
                Err(err) => {
                    if loaded.contains(&block_id) {
                        warn!(block = %block_id, err = %err, "failed to check block owner but block is kept because was previously loaded");
                    } else {
                        warn!(block = %block_id, err = %err, "failed to check block owner and block has been excluded because was not previously loaded");
                        synced.with_label_values(&[SHARD_EXCLUDED_META]).inc();
                        metas.remove(&block_id);
                    }
                }
                Ok(set) => {
                    if set.includes(&self.instance_addr) {
                        continue;
                    }

                    if loaded.contains(&block_id)
                        && subring
                            .get_with_options(key, BlocksOwnerRead, opts)
                            .is_err()
                    {
                        continue;
                    }

                    synced.with_label_values(&[SHARD_EXCLUDED_META]).inc();
                    metas.remove(&block_id);
                }
            }
        }
        Ok(())
    }
}

pub fn get_shuffle_sharding_subring(
    ring: &Arc<Ring>,
    user_id: &str,
    limits: &dyn ShardingLimits,
) -> Arc<Ring> {
    let per_zone = limits.store_gateway_tenant_shard_size_per_zone(user_id);
    let shard_size = if per_zone > 0 {
        let mut zones_count = ring.zones_count() as i64;
        if zones_count == 0 {
            zones_count = 1;
        }
        per_zone * zones_count
    } else {
        limits.store_gateway_tenant_shard_size(user_id)
    };

    if shard_size <= 0 {
        return Arc::clone(ring);
    }
    ring.shuffle_shard(user_id, shard_size as usize)
}

pub const BLOCKS_OWNER_SYNC_OPERATION: Operation = BlocksOwnerSync;

/// Go: shardingMetadataFilterAdapter. Tracks the last synced block set so
/// blocks this instance already owns are kept when the ring check fails.
pub struct ShardingMetadataFilter {
    user_id: String,
    strategy: Arc<dyn ShardingStrategy>,
    last_blocks: parking_lot::Mutex<HashSet<Ulid>>,
}

impl ShardingMetadataFilter {
    pub fn new(user_id: impl Into<String>, strategy: Arc<dyn ShardingStrategy>) -> Self {
        Self {
            user_id: user_id.into(),
            strategy,
            last_blocks: parking_lot::Mutex::new(HashSet::new()),
        }
    }
}

#[async_trait]
impl crate::metadata_fetcher_filters::MetadataFilter for ShardingMetadataFilter {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &prometheus::GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        let loaded = self.last_blocks.lock().clone();
        self.strategy
            .filter_blocks(&self.user_id, metas, &loaded, synced)
            .map_err(MetaFetcherError::Filter)?;
        *self.last_blocks.lock() = metas.keys().copied().collect();
        Ok(())
    }
}
