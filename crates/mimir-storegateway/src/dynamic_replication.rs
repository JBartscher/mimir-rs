//! Ported from github.com/grafana/mimir/pkg/storegateway/dynamic_replication.go

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_storage::tsdb_blocks::bucketindex::Block;

pub const ERR_INVALID_DYNAMIC_REPLICATION_MAX_TIME_THRESHOLD: &str =
    "invalid dynamic replication max time threshold, the value must be at least one hour";
pub const ERR_INVALID_DYNAMIC_REPLICATION_FACTOR: &str =
    "invalid dynamic replication factor, the value must be at least 2";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DynamicReplicationConfig {
    pub enabled: bool,
    pub max_time_threshold: Duration,
    pub multiple: i64,
}

impl Default for DynamicReplicationConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_time_threshold: Duration::from_secs(25 * 3600),
            multiple: 5,
        }
    }
}

impl DynamicReplicationConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.enabled {
            if self.max_time_threshold < Duration::from_secs(3600) {
                return Err(ERR_INVALID_DYNAMIC_REPLICATION_MAX_TIME_THRESHOLD.to_string());
            }
            if self.multiple < 2 {
                return Err(ERR_INVALID_DYNAMIC_REPLICATION_FACTOR.to_string());
            }
        }
        Ok(())
    }
}

/// A TSDB block that may be eligible for expanded replication.
pub trait ReplicatedBlock {
    fn get_min_time(&self) -> SystemTime;
    fn get_max_time(&self) -> SystemTime;
}

impl ReplicatedBlock for Block {
    fn get_min_time(&self) -> SystemTime {
        millis_to_time(self.min_time)
    }

    fn get_max_time(&self) -> SystemTime {
        millis_to_time(self.max_time)
    }
}

impl ReplicatedBlock for mimir_storage::BlockMeta {
    fn get_min_time(&self) -> SystemTime {
        millis_to_time(self.min_time)
    }

    fn get_max_time(&self) -> SystemTime {
        millis_to_time(self.max_time)
    }
}

fn millis_to_time(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs())
    }
}

pub trait DynamicReplication: Send + Sync {
    fn eligible_for_sync(&self, b: &dyn ReplicatedBlock) -> (bool, i64);
    fn eligible_for_querying(&self, b: &dyn ReplicatedBlock) -> (bool, i64);
    fn max_replication_factor(&self) -> i64;
}

#[derive(Clone, Debug)]
pub struct NopDynamicReplication {
    replication_factor: i64,
}

impl NopDynamicReplication {
    pub fn new(default_replication_factor: i64) -> Self {
        Self {
            replication_factor: default_replication_factor,
        }
    }
}

impl DynamicReplication for NopDynamicReplication {
    fn eligible_for_sync(&self, _b: &dyn ReplicatedBlock) -> (bool, i64) {
        (false, 0)
    }

    fn eligible_for_querying(&self, _b: &dyn ReplicatedBlock) -> (bool, i64) {
        (false, 0)
    }

    fn max_replication_factor(&self) -> i64 {
        self.replication_factor
    }
}

#[derive(Clone)]
pub struct MaxTimeDynamicReplication {
    pub max_time_threshold: Duration,
    pub replication_factor: i64,
    pub grace_period: Duration,
    pub now: std::sync::Arc<dyn Fn() -> SystemTime + Send + Sync>,
}

impl MaxTimeDynamicReplication {
    pub fn new(
        max_time_threshold: Duration,
        replication_factor: i64,
        grace_period: Duration,
    ) -> Self {
        Self {
            max_time_threshold,
            replication_factor,
            grace_period,
            now: std::sync::Arc::new(SystemTime::now),
        }
    }

    fn duration_since(now: SystemTime, t: SystemTime) -> Duration {
        now.duration_since(t).unwrap_or(Duration::ZERO)
    }
}

impl DynamicReplication for MaxTimeDynamicReplication {
    fn eligible_for_sync(&self, b: &dyn ReplicatedBlock) -> (bool, i64) {
        let max_time_delta = Self::duration_since((self.now)(), b.get_max_time());
        (
            max_time_delta <= self.max_time_threshold + self.grace_period,
            self.replication_factor,
        )
    }

    fn eligible_for_querying(&self, b: &dyn ReplicatedBlock) -> (bool, i64) {
        let max_time_delta = Self::duration_since((self.now)(), b.get_max_time());
        (
            max_time_delta <= self.max_time_threshold,
            self.replication_factor,
        )
    }

    fn max_replication_factor(&self) -> i64 {
        self.replication_factor
    }
}
