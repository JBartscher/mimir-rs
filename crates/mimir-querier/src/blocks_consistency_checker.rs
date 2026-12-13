//! Blocks consistency tracking for store-gateway queries.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/blocks_consistency_checker.go

use std::collections::{HashMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::logging::{LogLevel, Logger};
use mimir_storage::tsdb_blocks::bucketindex::{Block, Blocks};
use prometheus::{Counter, Registry};
use ulid::Ulid;

pub const CHECKS_TOTAL_METRIC: &str = "cortex_querier_blocks_consistency_checks_total";
pub const CHECKS_FAILED_METRIC: &str = "cortex_querier_blocks_consistency_checks_failed_total";

fn counter(name: &str, help: &str, registry: Option<&Registry>) -> Counter {
    match Counter::new(name, help) {
        Ok(counter) => {
            if let Some(registry) = registry {
                let _ = registry.register(Box::new(counter.clone()));
            }
            counter
        }
        Err(err) => panic!("invalid metric {name}: {err}"),
    }
}

/// Checks that all blocks discovered from the bucket index were queried from store-gateways.
pub struct BlocksConsistency {
    pub upload_grace_period: Duration,
    pub checks_total: Counter,
    pub checks_failed: Counter,
}

impl BlocksConsistency {
    pub fn new(upload_grace_period: Duration, registry: Option<&Registry>) -> Self {
        Self {
            upload_grace_period,
            checks_total: counter(
                CHECKS_TOTAL_METRIC,
                "Total number of queries that needed to run with consistency checks. A consistency check is required when querying blocks from store-gateways to make sure that all blocks are queried.",
                registry,
            ),
            checks_failed: counter(
                CHECKS_FAILED_METRIC,
                "Total number of queries that failed consistency checks. A failed consistency check means that some of at least one block which had to be queried wasn't present in any of the store-gateways.",
                registry,
            ),
        }
    }

    /// Creates a consistency tracker from the known blocks. It filters out any block uploaded
    /// within uploadGracePeriod and with a deletion mark within deletionGracePeriod.
    pub fn new_tracker(
        &self,
        known_blocks: &Blocks,
        logger: Option<&dyn Logger>,
    ) -> BlocksConsistencyTracker {
        let mut blocks_to_track: HashMap<Ulid, Block> = HashMap::with_capacity(known_blocks.len());
        let now = SystemTime::now();
        for block in known_blocks.iter() {
            let uploaded_at = unix_time(block.uploaded_at);
            if !self.upload_grace_period.is_zero()
                && now
                    .duration_since(uploaded_at)
                    .map(|elapsed| elapsed < self.upload_grace_period)
                    .unwrap_or(true)
            {
                if let Some(logger) = logger {
                    logger.log(
                        LogLevel::Debug,
                        &[
                            ("msg", "block skipped from consistency check because it was uploaded recently; block will be queried at most once but not retried and failures will not cause the query to fail"),
                            ("block", &block.id.to_string()),
                            ("uploadedAt", &format_rfc3339_utc_secs(block.uploaded_at)),
                        ],
                    );
                }
                continue;
            }
            blocks_to_track.insert(block.id, block.clone());
        }

        BlocksConsistencyTracker {
            checks_failed: self.checks_failed.clone(),
            checks_total: self.checks_total.clone(),
            tracked: blocks_to_track,
            queried: HashSet::new(),
        }
    }
}

fn unix_time(secs: i64) -> SystemTime {
    if secs >= 0 {
        UNIX_EPOCH
            .checked_add(Duration::from_secs(secs as u64))
            .unwrap_or(UNIX_EPOCH)
    } else {
        UNIX_EPOCH
            .checked_sub(Duration::from_secs(secs.unsigned_abs()))
            .unwrap_or(UNIX_EPOCH)
    }
}

fn format_rfc3339_utc_secs(secs: i64) -> String {
    mimir_common::logging::format_rfc3339_utc(unix_time(secs))
}

pub struct BlocksConsistencyTracker {
    pub checks_total: Counter,
    pub checks_failed: Counter,
    pub tracked: HashMap<Ulid, Block>,
    pub queried: HashSet<Ulid>,
}

impl BlocksConsistencyTracker {
    /// Takes blocks which can be all queried blocks so far or only blocks queried since the last
    /// call to Check. Returns the blocks which haven't been seen in any call to Check yet.
    pub fn check(&mut self, queried_blocks: &[Ulid]) -> Blocks {
        for block_id in queried_blocks {
            if self.tracked.contains_key(block_id) {
                self.queried.insert(*block_id);
            }
        }

        let mut missing = Blocks::default();
        for (id, block) in &self.tracked {
            if !self.queried.contains(id) {
                missing.0.push(block.clone());
            }
        }
        missing
    }

    /// Should be called once the request tracked by this tracker has been completed.
    pub fn complete(&self) {
        self.checks_total.inc();
        if self.queried.len() < self.tracked.len() {
            self.checks_failed.inc();
        }
    }
}
