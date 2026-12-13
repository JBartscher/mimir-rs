//! Compactor scheduler configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/scheduler.go
//! and persistence_bbolt.go.

use std::time::Duration;

use mimir_config::{FlagSet, GoDuration};
use serde::{Deserialize, Serialize};

pub use super::lane_policy::LanePolicyConfig;
pub use super::persistence_bbolt::BboltConfig;
pub use crate::config::SchedulerClientConfig;

pub const PERSISTENCE_TYPE_NONE: &str = "none";
pub const PERSISTENCE_TYPE_BBOLT: &str = "bbolt";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TenantDiscoveryBackoffConfig {
    pub min_period: GoDuration,
    pub max_period: GoDuration,
    pub max_retries: i64,
}

impl Default for TenantDiscoveryBackoffConfig {
    fn default() -> Self {
        Self {
            min_period: GoDuration::from_millis(100),
            max_period: GoDuration::from_secs(10),
            max_retries: 10,
        }
    }
}

impl TenantDiscoveryBackoffConfig {
    pub fn register_flags_with_prefix<T: 'static>(
        &self,
        prefix: &str,
        f: &mut FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        f.go_duration_var(
            &format!("{prefix}.backoff-min-period"),
            self.min_period,
            "Minimum delay when backing off.",
            move |t| &get(t).min_period,
            move |t| &mut get_mut(t).min_period,
        );
        f.go_duration_var(
            &format!("{prefix}.backoff-max-period"),
            self.max_period,
            "Maximum delay when backing off.",
            move |t| &get(t).max_period,
            move |t| &mut get_mut(t).max_period,
        );
        f.i64_var(
            &format!("{prefix}.backoff-retries"),
            self.max_retries,
            "Number of times to backoff and retry before failing.",
            move |t| &get(t).max_retries,
            move |t| &mut get_mut(t).max_retries,
        );
    }

    pub fn to_backoff_config(&self) -> mimir_common::backoff::BackoffConfig {
        mimir_common::backoff::BackoffConfig {
            min_backoff: duration(self.min_period),
            max_backoff: duration(self.max_period),
            max_retries: self.max_retries.max(0) as usize,
        }
    }
}

fn duration(value: GoDuration) -> Duration {
    value.as_std().unwrap_or_default()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub max_leases: i64,
    pub lease_duration: GoDuration,
    pub planning_interval: GoDuration,
    pub maintenance_interval: GoDuration,
    pub maintenance_intervals_before_lease_expiration: i64,
    pub maintenance_intervals_before_cold_start_planning: i64,
    pub tenant_discovery_interval: GoDuration,
    pub tenant_discovery_backoff: TenantDiscoveryBackoffConfig,
    pub persistence_type: String,
    pub repeated_failure_report_threshold: i64,
    pub bbolt: BboltConfig,
    pub lane_policy: super::lane_policy::LanePolicyConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_leases: 3,
            lease_duration: GoDuration::from_secs(10 * 60),
            planning_interval: GoDuration::from_secs(30 * 60),
            maintenance_interval: GoDuration::from_secs(2 * 60),
            maintenance_intervals_before_lease_expiration: 3,
            maintenance_intervals_before_cold_start_planning: 5,
            tenant_discovery_interval: GoDuration::from_secs(10 * 60),
            tenant_discovery_backoff: TenantDiscoveryBackoffConfig::default(),
            persistence_type: PERSISTENCE_TYPE_BBOLT.to_owned(),
            repeated_failure_report_threshold: 2,
            bbolt: BboltConfig::default(),
            lane_policy: super::lane_policy::LanePolicyConfig {
                policy: super::lane_policy::LANE_POLICY_SIMPLE.to_owned(),
            },
        }
    }
}

impl Config {
    pub fn register_flags(&self, f: &mut FlagSet<Self>) {
        f.i64_var(
            "compactor-scheduler.max-leases",
            self.max_leases,
            "The maximum number of times a compaction job can be retried before it is removed. Leases that are reassigned due to an interrupted worker do not count against this limit. 0 for no limit.",
            |t| &t.max_leases,
            |t| &mut t.max_leases,
        );
        f.go_duration_var(
            "compactor-scheduler.lease-duration",
            self.lease_duration,
            "The duration of time without contact until the scheduler is able to lease a work item to another worker.",
            |t| &t.lease_duration,
            |t| &mut t.lease_duration,
        );
        f.go_duration_var(
            "compactor-scheduler.planning-interval",
            self.planning_interval,
            "The duration of time between when plan jobs are submitted aligned by UTC. Note that -compactor.first-level-compaction-wait-period is accounted for during alignment of this interval.",
            |t| &t.planning_interval,
            |t| &mut t.planning_interval,
        );
        f.go_duration_var(
            "compactor-scheduler.maintenance-interval",
            self.maintenance_interval,
            "The duration of time between when maintenance tasks are performed on job trackers. This includes lease expiration and plan job submission checks.",
            |t| &t.maintenance_interval,
            |t| &mut t.maintenance_interval,
        );
        f.i64_var(
            "compactor-scheduler.maintenance-intervals-before-lease-expiration",
            self.maintenance_intervals_before_lease_expiration,
            "The number of maintenance intervals before lease expiration is enforced. Nonpositive values are all treated as zero.",
            |t| &t.maintenance_intervals_before_lease_expiration,
            |t| &mut t.maintenance_intervals_before_lease_expiration,
        );
        f.i64_var(
            "compactor-scheduler.maintenance-intervals-before-cold-start-planning",
            self.maintenance_intervals_before_cold_start_planning,
            "The number of maintenance intervals before planning occurs when starting from no recovered state. Nonpositive values are all treated as zero.",
            |t| &t.maintenance_intervals_before_cold_start_planning,
            |t| &mut t.maintenance_intervals_before_cold_start_planning,
        );
        f.go_duration_var(
            "compactor-scheduler.tenant-discovery-interval",
            self.tenant_discovery_interval,
            "The duration of time between bucket listings to discover new tenants.",
            |t| &t.tenant_discovery_interval,
            |t| &mut t.tenant_discovery_interval,
        );
        f.string_var(
            "compactor-scheduler.persistence-type",
            PERSISTENCE_TYPE_BBOLT,
            "The type of persistence the compactor scheduler should use. Valid values: none, bbolt",
            |t| &t.persistence_type,
            |t| &mut t.persistence_type,
        );
        f.i64_var(
            "compactor-scheduler.repeated-failure-report-threshold",
            self.repeated_failure_report_threshold,
            "The number of times a job can fail before a repeated failure is recorded. Reassignments due to an interrupted worker are not counted as a failure. 0 for no limit.",
            |t| &t.repeated_failure_report_threshold,
            |t| &mut t.repeated_failure_report_threshold,
        );
        self.tenant_discovery_backoff.register_flags_with_prefix(
            "compactor-scheduler.tenant-discovery-backoff",
            f,
            |t| &t.tenant_discovery_backoff,
            |t| &mut t.tenant_discovery_backoff,
        );
        self.lane_policy.register_flags_with_prefix(
            "compactor-scheduler.lane-policy",
            f,
            |t| &t.lane_policy,
            |t| &mut t.lane_policy,
        );
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.max_leases < 0 {
            return Err("compactor-scheduler.max-leases must be non-negative".to_owned());
        }
        if self.lease_duration.0 <= 0 {
            return Err("compactor-scheduler.lease-duration must be positive".to_owned());
        }
        if self.planning_interval.0 <= 0 {
            return Err("compactor-scheduler.planning-interval must be positive".to_owned());
        }
        if self.maintenance_interval.0 <= 0 {
            return Err("compactor-scheduler.maintenance-interval must be positive".to_owned());
        }
        if self.tenant_discovery_interval.0 <= 0 {
            return Err(
                "compactor-scheduler.tenant-discovery-interval must be positive".to_owned(),
            );
        }
        if self.repeated_failure_report_threshold < 0 {
            return Err(
                "compactor-scheduler.repeated-failure-report-threshold must be non-negative"
                    .to_owned(),
            );
        }
        if self.persistence_type == PERSISTENCE_TYPE_BBOLT {
            self.bbolt.validate().map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    pub fn max_leases(&self) -> usize {
        self.max_leases.max(0) as usize
    }

    pub fn repeated_failure_report_threshold(&self) -> usize {
        self.repeated_failure_report_threshold.max(0) as usize
    }

    pub fn lease_duration(&self) -> Duration {
        duration(self.lease_duration)
    }

    pub fn planning_interval(&self) -> Duration {
        duration(self.planning_interval)
    }

    pub fn maintenance_interval(&self) -> Duration {
        duration(self.maintenance_interval)
    }

    pub fn tenant_discovery_interval(&self) -> Duration {
        duration(self.tenant_discovery_interval)
    }

    pub fn intervals_before_lease_expiration(&self) -> usize {
        self.maintenance_intervals_before_lease_expiration.max(0) as usize
    }

    pub fn intervals_before_cold_start_planning(&self) -> usize {
        self.maintenance_intervals_before_cold_start_planning.max(0) as usize
    }
}
