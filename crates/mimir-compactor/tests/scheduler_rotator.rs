#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

//! Ports of pkg/compactor/scheduler/rotator_test.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_compactor::scheduler::job::{
    CompactionJob, TrackedCompactionJob, TrackedPlanJob, INFINITE_LEASES, PLAN_JOB_ID,
};
use mimir_compactor::scheduler::job_tracker::{JobTracker, MockClock};
use mimir_compactor::scheduler::lane_policy::{Lane, LanePolicy, SimpleLanePolicy};
use mimir_compactor::scheduler::metrics::new_scheduler_metrics;
use mimir_compactor::scheduler::persistence::NopJobPersister;
use mimir_compactor::scheduler::rotator::Rotator;
use prometheus::proto::MetricFamily;
use prometheus::Registry;

fn new_test_job_tracker(clock: Arc<MockClock>, name: &str) -> Arc<JobTracker> {
    let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
    let metrics = new_scheduler_metrics(Some(&Registry::new()), lane_policy.clone());
    Arc::new(JobTracker::new(
        Arc::new(NopJobPersister),
        name,
        clock,
        lane_policy,
        INFINITE_LEASES,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant(name),
    ))
}

fn new_rotator_for_test(
    maintenance_interval: Duration,
    intervals_before_cold_start_planning: usize,
    registry: &Registry,
) -> Arc<Rotator> {
    let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
    let metrics = new_scheduler_metrics(Some(registry), lane_policy.clone());
    Arc::new(Rotator::new(
        Duration::ZERO,
        Duration::ZERO,
        Duration::ZERO,
        maintenance_interval,
        0,
        intervals_before_cold_start_planning,
        lane_policy,
        metrics.pending_jobs_last_empty(),
        metrics.lane_pending_jobs_last_empty(),
    ))
}

fn new_tracker_with_pending_jobs(
    clock: Arc<MockClock>,
    name: &str,
    num_jobs: usize,
) -> Arc<JobTracker> {
    let tracker = new_test_job_tracker(clock.clone(), name);
    let mut jobs = Vec::new();
    for job in 0..num_jobs {
        jobs.push(TrackedCompactionJob::new(
            format!("{name}-{job}"),
            CompactionJob::new(Vec::new(), false),
            job as u32,
            0,
            clock.now(),
        ));
    }
    tracker.recover_from(jobs, None);
    tracker
}

fn add_tenant_with_pending_jobs(
    rotator: &Rotator,
    clock: Arc<MockClock>,
    name: &str,
    num_jobs: usize,
) {
    rotator.add_tenant(
        name.to_owned(),
        new_tracker_with_pending_jobs(clock, name, num_jobs),
    );
}

fn lease_tenant(rotator: &Rotator) -> String {
    let lanes = SimpleLanePolicy::new().all_lanes();
    let (response, ok) = rotator.lease_job(&lanes).unwrap();
    assert!(ok);
    response.unwrap().spec.unwrap().tenant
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
            return metric.get_gauge().get_value();
        }
    }
    0.0
}

// Upstream: pkg/compactor/scheduler/rotator_test.go::TestRotator_RecoverFrom_ColdStartDelay
#[test]
fn TestRotator_RecoverFrom_ColdStartDelay() {
    let maintenance_interval = Duration::from_secs(10 * 60);
    let intervals_before_cold_start_planning = 5;
    let now = SystemTime::now();
    let clock = Arc::new(MockClock::new(now));

    struct Case {
        name: &'static str,
        creation_time: SystemTime,
        job_trackers: Option<HashMap<String, Arc<JobTracker>>>,
        expected_intervals: usize,
    }

    let cases = vec![
        Case {
            name: "no delay, past",
            creation_time: now - Duration::from_secs(6 * 10 * 60),
            job_trackers: None,
            expected_intervals: 0,
        },
        Case {
            name: "partial delay, multiple",
            creation_time: now - Duration::from_secs(2 * 10 * 60),
            job_trackers: None,
            expected_intervals: 3,
        },
        Case {
            name: "partial delay, fractional",
            creation_time: now - Duration::from_secs(2 * 10 * 60 + 5 * 60),
            job_trackers: None,
            expected_intervals: 3,
        },
        Case {
            name: "full delay",
            creation_time: now,
            job_trackers: None,
            expected_intervals: intervals_before_cold_start_planning,
        },
        Case {
            name: "existing trackers do not bypass delay",
            creation_time: now,
            job_trackers: Some(HashMap::from([(
                "test".to_owned(),
                new_test_job_tracker(clock.clone(), "test"),
            )])),
            expected_intervals: intervals_before_cold_start_planning,
        },
        Case {
            name: "clock skew, creation time in future",
            creation_time: now + Duration::from_secs(10 * 60),
            job_trackers: None,
            expected_intervals: intervals_before_cold_start_planning,
        },
    ];

    for case in cases {
        let registry = Registry::new();
        let rotator = new_rotator_for_test(
            maintenance_interval,
            intervals_before_cold_start_planning,
            &registry,
        );
        rotator.set_clock(clock.clone());
        rotator.recover_from(case.job_trackers.unwrap_or_default(), case.creation_time);
        assert_eq!(
            rotator.intervals_before_cold_start_planning(),
            case.expected_intervals,
            "{}",
            case.name
        );
    }
}

// Upstream: pkg/compactor/scheduler/rotator_test.go::TestRotator_RemoveTenant
#[test]
fn TestRotator_RemoveTenant() {
    struct Case {
        name: &'static str,
        tenants: Vec<&'static str>,
        lease_first: usize,
        remove: &'static str,
        want: Vec<&'static str>,
    }
    let cases = vec![
        Case {
            name: "tenant the cursor already passed keeps order",
            tenants: vec!["a", "b", "c", "d", "e"],
            lease_first: 5,
            remove: "c",
            want: vec!["a", "b", "d", "e", "a", "b", "d", "e"],
        },
        Case {
            name: "next-up middle tenant does not skip",
            tenants: vec!["a", "b", "c", "d", "e"],
            lease_first: 2,
            remove: "c",
            want: vec!["d", "e", "a", "b", "d"],
        },
        Case {
            name: "next-up tail tenant wraps to front",
            tenants: vec!["a", "b", "c"],
            lease_first: 2,
            remove: "c",
            want: vec!["a", "b", "a", "b"],
        },
    ];

    for case in cases {
        let clock = Arc::new(MockClock::new(SystemTime::now()));
        let registry = Registry::new();
        let rotator = new_rotator_for_test(Duration::from_secs(60), 0, &registry);
        rotator.set_clock(clock.clone());
        for name in case.tenants {
            add_tenant_with_pending_jobs(&rotator, clock.clone(), name, 10);
        }
        for _ in 0..case.lease_first {
            lease_tenant(&rotator);
        }
        assert!(
            rotator.remove_tenant(case.remove).is_some(),
            "{}",
            case.name
        );
        let mut seen = Vec::new();
        for _ in 0..case.want.len() {
            seen.push(lease_tenant(&rotator));
        }
        assert_eq!(seen, case.want, "{}", case.name);
    }
}

// Upstream: pkg/compactor/scheduler/rotator_test.go::TestRotator_LeaseJob_ConcurrentLeasersDoNotSkipPendingWork
#[test]
fn TestRotator_LeaseJob_ConcurrentLeasersDoNotSkipPendingWork() {
    const NUM_EMPTIES: usize = 8;
    const JOB_COUNT: usize = 16;
    const TRIALS: usize = 50;

    for trial in 0..TRIALS {
        let clock = Arc::new(MockClock::new(SystemTime::now()));
        let registry = Registry::new();
        let rotator = new_rotator_for_test(Duration::from_secs(60), 0, &registry);
        rotator.set_clock(clock.clone());
        for i in 0..NUM_EMPTIES + 1 {
            let (name, num_jobs) = if i == NUM_EMPTIES / 2 {
                ("pending".to_owned(), JOB_COUNT)
            } else {
                (format!("empty{i}"), 0)
            };
            let tracker = new_tracker_with_pending_jobs(clock.clone(), &name, num_jobs);
            rotator.add_tenant(name.clone(), tracker);
            rotator.force_tenant_into_lane_for_test(name, Lane::Compaction);
        }

        let successes = Arc::new(AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..JOB_COUNT {
                let rotator = rotator.clone();
                let successes = successes.clone();
                scope.spawn(move || {
                    let lanes = SimpleLanePolicy::new().all_lanes();
                    if let Ok((_, true)) = rotator.lease_job(&lanes) {
                        successes.fetch_add(1, Ordering::SeqCst);
                    }
                });
            }
        });

        assert_eq!(
            successes.load(Ordering::SeqCst),
            JOB_COUNT,
            "trial {trial}: every leaser must succeed because the rotation has at least {JOB_COUNT} pending jobs"
        );
    }
}

// Upstream: pkg/compactor/scheduler/rotator_test.go::TestRotator_LeaseJob_LanePriority
#[test]
fn TestRotator_LeaseJob_LanePriority() {
    let clock = Arc::new(MockClock::new(SystemTime::now()));
    let registry = Registry::new();
    let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
    let metrics = new_scheduler_metrics(Some(&registry), lane_policy.clone());
    let rotator = Arc::new(Rotator::new(
        Duration::ZERO,
        Duration::ZERO,
        Duration::ZERO,
        Duration::from_secs(60),
        0,
        0,
        lane_policy.clone(),
        metrics.pending_jobs_last_empty(),
        metrics.lane_pending_jobs_last_empty(),
    ));

    let jt = Arc::new(JobTracker::new(
        Arc::new(NopJobPersister),
        "t1",
        clock.clone(),
        lane_policy.clone(),
        INFINITE_LEASES,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant("t1"),
    ));
    jt.recover_from(
        vec![TrackedCompactionJob::new(
            "first",
            CompactionJob::new(Vec::new(), false),
            1,
            2,
            clock.now(),
        )],
        Some(TrackedPlanJob::new(clock.now())),
    );
    rotator.add_tenant("t1".to_owned(), jt);

    let jt2 = Arc::new(JobTracker::new(
        Arc::new(NopJobPersister),
        "t2",
        clock.clone(),
        lane_policy,
        INFINITE_LEASES,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant("t2"),
    ));
    jt2.recover_from(
        vec![TrackedCompactionJob::new(
            "second",
            CompactionJob::new(Vec::new(), false),
            1,
            2,
            clock.now(),
        )],
        None,
    );
    rotator.add_tenant("t2".to_owned(), jt2);

    let (resp, ok) = rotator.lease_job(&[Lane::Compaction, Lane::Plan]).unwrap();
    assert!(ok);
    let resp = resp.unwrap();
    assert_eq!(resp.key.unwrap().id, "first");
    assert_eq!(resp.spec.unwrap().tenant, "t1");

    let (resp, ok) = rotator.lease_job(&[Lane::Plan, Lane::Compaction]).unwrap();
    assert!(ok);
    let resp = resp.unwrap();
    assert_eq!(resp.key.unwrap().id, PLAN_JOB_ID);
    assert_eq!(resp.spec.unwrap().tenant, "t1");

    let (_, ok) = rotator.lease_job(&[Lane::Plan]).unwrap();
    assert!(!ok);

    let (resp, ok) = rotator.lease_job(&[Lane::Plan, Lane::Compaction]).unwrap();
    assert!(ok);
    let resp = resp.unwrap();
    assert_eq!(resp.key.unwrap().id, "second");
    assert_eq!(resp.spec.unwrap().tenant, "t2");

    let (_, ok) = rotator.lease_job(&[Lane::Plan, Lane::Compaction]).unwrap();
    assert!(!ok);
}

// Upstream: pkg/compactor/scheduler/rotator_test.go::TestRotator_PendingJobsLastEmpty
#[test]
fn TestRotator_PendingJobsLastEmpty() {
    let now = SystemTime::now();
    let pending_tracker = |clock: Arc<MockClock>| {
        let tracker = new_test_job_tracker(clock.clone(), "t1");
        tracker.recover_from(Vec::new(), Some(TrackedPlanJob::new(clock.now())));
        tracker
    };

    enum Action {
        RecoverNone,
        RecoverPlan,
        RecoverCompaction,
        MaintenanceEmpty,
        RemoveLastTenant,
        MaintenanceCanceled,
        MaintenanceMovesToRotation,
    }

    struct Case {
        name: &'static str,
        action: Action,
        expected: f64,
        expected_plan: f64,
        expected_compaction: f64,
    }

    let unix = |time: SystemTime| {
        time.duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs() as f64
    };
    let cases = vec![
        Case {
            name: "recovery with no pending jobs",
            action: Action::RecoverNone,
            expected: unix(now),
            expected_plan: unix(now),
            expected_compaction: unix(now),
        },
        Case {
            name: "recovery with pending jobs leaves only their lane unset",
            action: Action::RecoverPlan,
            expected: 0.0,
            expected_plan: 0.0,
            expected_compaction: unix(now),
        },
        Case {
            name: "recovery with a pending compaction job leaves only the compaction lane unset",
            action: Action::RecoverCompaction,
            expected: 0.0,
            expected_plan: unix(now),
            expected_compaction: 0.0,
        },
        Case {
            name: "maintenance over empty rotation",
            action: Action::MaintenanceEmpty,
            expected: unix(now),
            expected_plan: unix(now),
            expected_compaction: unix(now),
        },
        Case {
            name: "removing the last tenant in rotation",
            action: Action::RemoveLastTenant,
            expected: unix(now + Duration::from_secs(60)),
            expected_plan: unix(now + Duration::from_secs(60)),
            expected_compaction: unix(now + Duration::from_secs(60)),
        },
        Case {
            name: "maintenance mid-shutdown records nothing",
            action: Action::MaintenanceCanceled,
            expected: 0.0,
            expected_plan: 0.0,
            expected_compaction: 0.0,
        },
        Case {
            name: "maintenance moving a tenant into a rotation still records the idle lanes",
            action: Action::MaintenanceMovesToRotation,
            expected: 0.0,
            expected_plan: 0.0,
            expected_compaction: unix(now),
        },
    ];

    for case in cases {
        let clock = Arc::new(MockClock::new(now));
        let registry = Registry::new();
        let rotator = new_rotator_for_test(Duration::ZERO, 0, &registry);
        rotator.set_clock(clock.clone());
        match case.action {
            Action::RecoverNone => rotator.recover_from(HashMap::new(), now),
            Action::RecoverPlan => {
                rotator.recover_from(
                    HashMap::from([("t1".to_owned(), pending_tracker(clock.clone()))]),
                    now,
                );
            }
            Action::RecoverCompaction => {
                let tracker = new_test_job_tracker(clock.clone(), "t1");
                tracker.recover_from(
                    vec![TrackedCompactionJob::new(
                        "c1",
                        CompactionJob::new(Vec::new(), false),
                        1,
                        0,
                        clock.now(),
                    )],
                    None,
                );
                rotator.recover_from(HashMap::from([("t1".to_owned(), tracker)]), now);
            }
            Action::MaintenanceEmpty => rotator.maintenance(false, false),
            Action::RemoveLastTenant => {
                rotator.add_tenant("t1".to_owned(), pending_tracker(clock.clone()));
                clock.advance(Duration::from_secs(60));
                let _ = rotator.remove_tenant("t1");
            }
            Action::MaintenanceCanceled => {
                let ctx = mimir_common::services::ServiceContext::background();
                ctx.cancel();
                rotator.maintenance_with_context(Some(&ctx), false, false);
            }
            Action::MaintenanceMovesToRotation => {
                let tracker = new_test_job_tracker(clock.clone(), "t1");
                rotator.add_tenant("t1".to_owned(), tracker);
                rotator.maintenance(false, true);
            }
        }

        assert_eq!(
            metric_with_labels(
                &registry,
                "cortex_compactor_scheduler_lane_pending_jobs_last_empty_timestamp_seconds",
                &[("lane", "plan")]
            ),
            case.expected_plan,
            "{}",
            case.name
        );
        assert_eq!(
            metric_with_labels(
                &registry,
                "cortex_compactor_scheduler_lane_pending_jobs_last_empty_timestamp_seconds",
                &[("lane", "compaction")]
            ),
            case.expected_compaction,
            "{}",
            case.name
        );
        assert_eq!(
            metric_with_labels(
                &registry,
                "cortex_compactor_scheduler_pending_jobs_last_empty_timestamp_seconds",
                &[]
            ),
            case.expected,
            "{}",
            case.name
        );
    }
}
