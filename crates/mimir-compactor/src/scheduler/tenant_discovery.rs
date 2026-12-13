//! Periodic tenant discovery backed by bucket scanning.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/tenant_discovery.go.

use std::collections::HashSet;
use std::sync::Arc;

use mimir_common::backoff::{Backoff, BackoffConfig};
use mimir_storage::BucketClient;
use parking_lot::{Mutex, RwLock};
use tracing::{info, warn};

use super::config::Config;
use super::job_tracker::{Clock, JobTracker};
use super::lane_policy::LanePolicy;
use super::metrics::SchedulerMetrics;
use super::persistence::{JobPersistenceManager, PersistenceError, TenantAllowList};
use super::rotator::Rotator;

pub struct TenantDiscoverer {
    clock: RwLock<Arc<dyn Clock>>,
    lane_policy: Arc<dyn LanePolicy>,
    allowed_tenants: TenantAllowList,
    bucket: BucketClient,
    jpm: Arc<dyn JobPersistenceManager>,
    metrics: Arc<SchedulerMetrics>,
    tenant_discovery_backoff: BackoffConfig,
    tenant_discovery_interval: std::time::Duration,
    rotator: Arc<Rotator>,
    max_leases: usize,
    repeated_failure_report_threshold: usize,
    known_tenants: Mutex<HashSet<String>>,
}

impl TenantDiscoverer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: &Config,
        lane_policy: Arc<dyn LanePolicy>,
        allow_list: TenantAllowList,
        rotator: Arc<Rotator>,
        bucket: BucketClient,
        jpm: Arc<dyn JobPersistenceManager>,
        metrics: Arc<SchedulerMetrics>,
    ) -> Self {
        Self {
            clock: RwLock::new(Arc::new(super::job_tracker::SystemClock)),
            lane_policy,
            allowed_tenants: allow_list,
            bucket,
            jpm,
            metrics,
            tenant_discovery_backoff: cfg.tenant_discovery_backoff.to_backoff_config(),
            tenant_discovery_interval: cfg.tenant_discovery_interval(),
            rotator,
            max_leases: cfg.max_leases(),
            repeated_failure_report_threshold: cfg.repeated_failure_report_threshold(),
            known_tenants: Mutex::new(HashSet::new()),
        }
    }

    pub fn set_clock(&self, clock: Arc<dyn Clock>) {
        *self.clock.write() = clock;
    }

    pub fn set_clock_shared(self: &Arc<Self>, clock: Arc<dyn Clock>) {
        self.set_clock(clock);
    }

    pub fn recover_from(&self, job_trackers: &std::collections::HashMap<String, Arc<JobTracker>>) {
        let mut known = self.known_tenants.lock();
        for tenant in job_trackers.keys() {
            known.insert(tenant.clone());
        }
    }

    pub fn known_tenants(&self) -> Vec<String> {
        let mut tenants: Vec<String> = self.known_tenants.lock().iter().cloned().collect();
        tenants.sort();
        tenants
    }

    pub async fn start(&self) -> Result<(), PersistenceError> {
        let mut backoff = Backoff::new(self.tenant_discovery_backoff);
        while backoff.ongoing() {
            match self.discover_tenants().await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    warn!(error = %err, "failed tenant discovery");
                    let delay = backoff.next_delay();
                    tokio::time::sleep(delay).await;
                }
            }
        }
        Err(PersistenceError::Message(
            "failed to discover users for the compactor scheduler".to_owned(),
        ))
    }

    pub async fn iter(&self) {
        let _ = self.discover_tenants().await;
    }

    pub fn tenant_discovery_interval(&self) -> std::time::Duration {
        self.tenant_discovery_interval
    }

    pub async fn discover_tenants(&self) -> Result<(), PersistenceError> {
        let tenants = mimir_storage::list_users(&self.bucket)
            .await
            .map_err(|err| PersistenceError::Message(err.to_string()))?;
        let seen: HashSet<String> = tenants
            .iter()
            .filter(|tenant| self.allowed_tenants.is_allowed(tenant))
            .cloned()
            .collect();

        for tenant in &seen {
            if self.known_tenants.lock().contains(tenant) {
                continue;
            }
            let persister = match self.jpm.initialize_tenant(tenant) {
                Ok(persister) => persister,
                Err(err) => {
                    warn!(user = tenant, error = %err, "failed initializing tenant");
                    continue;
                }
            };
            let tracker = Arc::new(JobTracker::new(
                persister,
                tenant.clone(),
                self.clock.read().clone(),
                self.lane_policy.clone(),
                self.max_leases,
                self.repeated_failure_report_threshold,
                self.metrics.new_tracker_metrics_for_tenant(tenant),
            ));
            self.rotator.add_tenant(tenant.clone(), tracker);
            self.known_tenants.lock().insert(tenant.clone());
        }

        let known: Vec<String> = self.known_tenants.lock().iter().cloned().collect();
        for tenant in known {
            if seen.contains(&tenant) {
                continue;
            }
            let Some(tracker) = self.rotator.remove_tenant(&tenant) else {
                warn!(user = tenant, "attempted to remove tenant from rotator, but the tenant was unexpectedly missing");
                continue;
            };
            if let Err(err) = tracker.persister().drop_tenant() {
                warn!(user = tenant, error = %err, "failed removing tenant bucket from compactor scheduler");
                self.rotator.add_tenant(tenant, tracker);
                continue;
            }
            self.known_tenants.lock().remove(&tenant);
            tracker.cleanup_metrics();
            info!(
                user = tenant,
                "removed empty tenant from compactor scheduler"
            );
        }

        Ok(())
    }
}
