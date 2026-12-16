#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

//! Ports of pkg/compactor/scheduler/scheduler_test.go.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_compactor::scheduler::config::Config;
use mimir_compactor::scheduler::job_tracker::MockClock;
use mimir_compactor::scheduler::persistence::{NopJobPersistenceManager, TenantAllowList};
use mimir_compactor::scheduler::scheduler::Scheduler;
use mimir_proto::compactorschedulerpb::{
    CompactionJob, LeaseJobRequest, PlannedCompactionJob, PlannedJobsRequest,
    UpdateCompactionJobRequest, UpdatePlanJobRequest, UpdateType,
};
use mimir_storage::BucketClient;
use prometheus::proto::MetricFamily;
use prometheus::Registry;

fn new_test_scheduler_config() -> Config {
    Config {
        tenant_discovery_interval: mimir_config::GoDuration::from_secs(3600),
        ..Config::default()
    }
}

fn find_family(registry: &Registry, name: &str) -> Option<MetricFamily> {
    registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == name)
}

fn metric_with_labels(registry: &Registry, name: &str, labels: &[(&str, &str)]) -> f64 {
    let Some(family) = find_family(registry, name) else {
        return 0.0;
    };
    for metric in family.get_metric() {
        let matched = labels.iter().all(|(key, value)| {
            metric
                .get_label()
                .iter()
                .any(|label| label.get_name() == *key && label.get_value() == *value)
        });
        if matched {
            if metric.has_counter() {
                return metric.get_counter().get_value();
            }
            return metric.get_gauge().get_value();
        }
    }
    0.0
}

fn assert_completed(registry: &Registry, plan_count: f64, compaction_count: f64, message: &str) {
    assert_eq!(
        metric_with_labels(
            registry,
            "cortex_compactor_scheduler_jobs_completed_total",
            &[("job_type", "plan")]
        ),
        plan_count,
        "{message}"
    );
    assert_eq!(
        metric_with_labels(
            registry,
            "cortex_compactor_scheduler_jobs_completed_total",
            &[("job_type", "compaction")]
        ),
        compaction_count,
        "{message}"
    );
}

fn assert_incomplete_bytes(registry: &Registry, split_bytes: f64, merge_bytes: f64, message: &str) {
    assert_eq!(
        metric_with_labels(
            registry,
            "cortex_compactor_scheduler_incomplete_compaction_jobs_bytes",
            &[("compaction_type", "split"), ("lane", "compaction")]
        ),
        split_bytes,
        "{message}"
    );
    assert_eq!(
        metric_with_labels(
            registry,
            "cortex_compactor_scheduler_incomplete_compaction_jobs_bytes",
            &[("compaction_type", "merge"), ("lane", "compaction")]
        ),
        merge_bytes,
        "{message}"
    );
}

async fn new_test_scheduler(bucket: BucketClient, cfg: Config) -> (Arc<Scheduler>, Registry) {
    let registry = Registry::new();
    let compactor_cfg = mimir_compactor::config::Config {
        first_level_compaction_wait_period: mimir_config::GoDuration::from_secs(15 * 60),
        ..mimir_compactor::config::Config::default()
    };
    let scheduler = Scheduler::new_compactor_scheduler(
        &compactor_cfg,
        cfg,
        TenantAllowList::allow_all(),
        bucket,
        Arc::new(NopJobPersistenceManager),
        Some(&registry),
    )
    .unwrap();
    scheduler.start_and_await_running().await.unwrap();
    for _ in 0..100 {
        if scheduler.is_running() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(scheduler.is_running());
    (scheduler, registry)
}

async fn make_bucket() -> BucketClient {
    let bucket = BucketClient::new_in_memory("test");
    bucket
        .upload("tenant1/placeholder", Vec::new())
        .await
        .unwrap();
    bucket
}

async fn stop(scheduler: Arc<Scheduler>) {
    scheduler.stop_and_await_terminated().await.unwrap();
}

// Upstream: pkg/compactor/scheduler/scheduler_test.go::TestScheduler_JobLifecycleMetrics
#[tokio::test]
async fn TestScheduler_JobLifecycleMetrics() {
    let bucket = make_bucket().await;
    let (scheduler, registry) = new_test_scheduler(bucket, new_test_scheduler_config()).await;
    scheduler.rotator().maintenance(false, true);

    let lease_resp = scheduler
        .lease_job(&LeaseJobRequest {
            worker_id: "worker1".to_owned(),
            lane_requests: Vec::new(),
        })
        .unwrap();
    assert!(lease_resp.key.is_some());
    let tenant = lease_resp.spec.as_ref().unwrap().tenant.clone();
    scheduler
        .update_plan_job(&UpdatePlanJobRequest {
            tenant: tenant.clone(),
            key: lease_resp.key.clone(),
            update: UpdateType::UPDATE_TYPE_ABANDON as i32,
        })
        .unwrap();
    assert_completed(&registry, 0.0, 0.0, "plan job abandoned");

    scheduler.rotator().maintenance(false, true);
    let lease_resp = scheduler
        .lease_job(&LeaseJobRequest {
            worker_id: "worker1".to_owned(),
            lane_requests: Vec::new(),
        })
        .unwrap();
    assert!(lease_resp.key.is_some());
    let tenant = lease_resp.spec.as_ref().unwrap().tenant.clone();
    scheduler
        .planned_jobs(&PlannedJobsRequest {
            key: lease_resp.key,
            tenant,
            jobs: vec![
                PlannedCompactionJob {
                    id: "compaction-job-1".to_owned(),
                    job: Some(CompactionJob {
                        block_ids: vec![b"block-a".to_vec()],
                        split: true,
                        total_blocks_bytes: 100,
                    }),
                },
                PlannedCompactionJob {
                    id: "compaction-job-2".to_owned(),
                    job: Some(CompactionJob {
                        block_ids: vec![b"block-b".to_vec()],
                        split: false,
                        total_blocks_bytes: 200,
                    }),
                },
            ],
        })
        .unwrap();
    assert_completed(&registry, 1.0, 0.0, "plan job completed");
    assert_incomplete_bytes(&registry, 100.0, 200.0, "two compaction jobs pending");

    let lease_resp = scheduler
        .lease_job(&LeaseJobRequest {
            worker_id: "worker1".to_owned(),
            lane_requests: Vec::new(),
        })
        .unwrap();
    assert!(lease_resp.key.is_some());
    assert_incomplete_bytes(
        &registry,
        100.0,
        200.0,
        "first compaction job leased (still incomplete)",
    );
    scheduler
        .update_compaction_job(&UpdateCompactionJobRequest {
            tenant: lease_resp.spec.as_ref().unwrap().tenant.clone(),
            key: lease_resp.key,
            update: UpdateType::UPDATE_TYPE_ABANDON as i32,
        })
        .unwrap();
    assert_completed(&registry, 1.0, 0.0, "compaction job abandoned");
    assert_incomplete_bytes(
        &registry,
        0.0,
        200.0,
        "first compaction job abandoned (bytes removed)",
    );

    let lease_resp = scheduler
        .lease_job(&LeaseJobRequest {
            worker_id: "worker1".to_owned(),
            lane_requests: Vec::new(),
        })
        .unwrap();
    assert!(lease_resp.key.is_some());
    scheduler
        .update_compaction_job(&UpdateCompactionJobRequest {
            tenant: lease_resp.spec.as_ref().unwrap().tenant.clone(),
            key: lease_resp.key,
            update: UpdateType::UPDATE_TYPE_COMPLETE as i32,
        })
        .unwrap();
    assert_completed(&registry, 1.0, 1.0, "compaction job completed");
    assert_incomplete_bytes(&registry, 0.0, 0.0, "all compaction jobs complete");

    stop(scheduler).await;
}

// Upstream: pkg/compactor/scheduler/scheduler_test.go::TestScheduler_RepeatedJobFailures
#[tokio::test]
async fn TestScheduler_RepeatedJobFailures() {
    let assert_counter = |registry: &Registry, expected: f64| {
        assert_eq!(
            metric_with_labels(
                registry,
                "cortex_compactor_scheduler_repeated_job_failures_total",
                &[]
            ),
            expected
        );
    };

    let bucket = make_bucket().await;
    let (scheduler, registry) = new_test_scheduler(bucket, new_test_scheduler_config()).await;
    scheduler.rotator().maintenance(false, true);
    let lease_and_cancel = || {
        let resp = scheduler
            .lease_job(&LeaseJobRequest {
                worker_id: "worker1".to_owned(),
                lane_requests: Vec::new(),
            })
            .unwrap();
        assert!(resp.key.is_some());
        scheduler
            .update_plan_job(&UpdatePlanJobRequest {
                tenant: resp.spec.as_ref().unwrap().tenant.clone(),
                key: resp.key,
                update: UpdateType::UPDATE_TYPE_REASSIGN as i32,
            })
            .unwrap();
    };
    for _ in 0..scheduler.cfg().repeated_failure_report_threshold() {
        lease_and_cancel();
    }
    assert_counter(&registry, 0.0);
    lease_and_cancel();
    assert_counter(&registry, 1.0);
    stop(scheduler).await;

    let bucket = make_bucket().await;
    let mut cfg = new_test_scheduler_config();
    cfg.lease_duration = mimir_config::GoDuration::from_secs(60);
    let registry = Registry::new();
    let compactor_cfg = mimir_compactor::config::Config {
        first_level_compaction_wait_period: mimir_config::GoDuration::from_secs(15 * 60),
        ..mimir_compactor::config::Config::default()
    };
    let clock = Arc::new(MockClock::new(SystemTime::now()));
    let scheduler = Scheduler::new_compactor_scheduler(
        &compactor_cfg,
        cfg,
        TenantAllowList::allow_all(),
        bucket,
        Arc::new(NopJobPersistenceManager),
        Some(&registry),
    )
    .unwrap();
    scheduler.set_clock(clock.clone());
    scheduler.start_and_await_running().await.unwrap();
    for _ in 0..100 {
        if scheduler.is_running() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(scheduler.is_running());
    scheduler.rotator().maintenance(false, true);

    let lease_and_expire = || {
        let resp = scheduler
            .lease_job(&LeaseJobRequest {
                worker_id: "worker1".to_owned(),
                lane_requests: Vec::new(),
            })
            .unwrap();
        assert!(resp.key.is_some());
        clock.advance(Duration::from_secs(60) + Duration::from_nanos(1));
        scheduler.rotator().maintenance(true, false);
    };
    for _ in 0..scheduler.cfg().repeated_failure_report_threshold() {
        lease_and_expire();
    }
    assert_counter(&registry, 0.0);
    lease_and_expire();
    assert_counter(&registry, 1.0);
    stop(scheduler).await;
}
