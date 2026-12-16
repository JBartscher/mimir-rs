//! Ported from github.com/grafana/mimir/pkg/ruler/rule_concurrency_test.go.

use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};
use std::time::Duration;

use crate::manager::{RuleGroupsByUser, RulesLimits};
use crate::query_utils::rule_concurrency::{
    split_group_into_batches, ConcurrencyLimits, DynamicSemaphore,
    MultiTenantConcurrencyController, RuleConcurrencyController, RuleGroupInfo, RuleNode,
};

struct Limits(i64);
impl ConcurrencyLimits for Limits {
    fn max_independent_rule_evaluation_concurrency(&self, _tenant: &str) -> i64 {
        self.0
    }
}

// Upstream: pkg/ruler/rule_concurrency_test.go::TestDynamicSemaphore
#[test]
fn test_dynamic_semaphore() {
    let limit = Arc::new(AtomicI64::new(2));
    let limit_for_sem = limit.clone();
    let sema = DynamicSemaphore::new(move || limit_for_sem.load(Ordering::SeqCst));
    assert!(sema.try_acquire());
    assert!(sema.try_acquire());
    assert!(!sema.try_acquire());
    assert!(sema.release());
    assert!(sema.try_acquire());

    limit.store(3, Ordering::SeqCst);
    assert!(sema.try_acquire());
    assert!(sema.release());
    assert!(sema.try_acquire());
    assert_eq!(sema.acquired(), 3);
    assert!(sema.release());
    assert!(sema.release());
    assert!(sema.release());
    assert_eq!(sema.acquired(), 0);

    limit.store(1, Ordering::SeqCst);
    assert!(sema.try_acquire());
    assert!(!sema.try_acquire());
    assert!(sema.release());
    assert!(sema.try_acquire());
    assert!(!sema.try_acquire());
    assert!(sema.release());
    assert_eq!(sema.acquired(), 0);
}

// Upstream: pkg/ruler/rule_concurrency_test.go::TestMultiTenantConcurrencyController
#[test]
fn test_multi_tenant_concurrency_controller() {
    let limits = Arc::new(Limits(2));
    let controller = MultiTenantConcurrencyController::new(3, 50.0, limits);
    let user1 = controller.new_tenant_controller("user1");
    let user2 = controller.new_tenant_controller("user2");
    let group = RuleGroupInfo::default();
    assert!(user1.allow(&group, 0));
    assert!(user1.allow(&group, 0));
    assert!(!user1.allow(&group, 0));
    assert!(user2.allow(&group, 0));
    assert!(!user2.allow(&group, 0));
    assert_eq!(user1.acquired_tenant_slots(), 2);
    assert_eq!(user2.acquired_tenant_slots(), 1);
    user1.done();
    assert!(user2.allow(&group, 0));
    assert!(!user1.allow(&group, 0));
    user1.done();
    user2.done();
    user2.done();

    let user3a = controller.new_tenant_controller("user3");
    let user3b = controller.new_tenant_controller("user3");
    assert!(user3a.allow(&group, 0));
    assert!(user3a.allow(&group, 0));
    assert!(user3b.allow(&group, 0));
}

// Upstream: pkg/ruler/rule_concurrency_test.go::TestSplitGroupIntoBatches
#[test]
fn test_split_group_into_batches() {
    let group = RuleGroupInfo::from_dependencies(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::ZERO,
        vec![Some(vec![]), Some(vec![0]), Some(vec![1]), Some(vec![1])],
    );
    let batches = split_group_into_batches(&group).unwrap();
    assert_eq!(batches.len(), 3);
    assert_eq!(batches[0], vec![0]);
    assert_eq!(batches[1], vec![1]);
    assert_eq!(batches[2], vec![2, 3]);
    let unresolved = RuleGroupInfo::from_dependencies(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::ZERO,
        vec![Some(vec![1]), Some(vec![0])],
    );
    assert!(split_group_into_batches(&unresolved).is_none());

    let independent = RuleGroupInfo::from_dependencies(
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::ZERO,
        vec![Some(vec![]), Some(vec![]), Some(vec![]), Some(vec![])],
    );
    let batches = split_group_into_batches(&independent).unwrap();
    assert_eq!(batches, vec![vec![0, 1, 2, 3]]);

    let unknown = RuleGroupInfo {
        rules: vec![RuleNode {
            dependencies: Vec::new(),
            dependents: Vec::new(),
            dependencies_computed: false,
        }],
        ..Default::default()
    };
    assert!(split_group_into_batches(&unknown).is_none());
    let _ = RuleGroupsByUser::new();
}

// Upstream: pkg/ruler/rule_concurrency_test.go::TestGroupAtRisk
#[test]
fn test_group_at_risk() {
    let controller = MultiTenantConcurrencyController::new(3, 50.0, Arc::new(Limits(2)))
        .new_tenant_controller("user1");
    let group = RuleGroupInfo {
        interval: Duration::from_millis(10),
        evaluation_time: Duration::from_millis(5),
        ..Default::default()
    };
    assert!(controller.is_group_at_risk(&group));
    let group = RuleGroupInfo {
        interval: Duration::from_millis(10),
        evaluation_time: Duration::from_millis(4),
        ..Default::default()
    };
    assert!(!controller.is_group_at_risk(&group));
    let group = RuleGroupInfo {
        interval: Duration::from_millis(10),
        evaluation_time: Duration::ZERO,
        rule_evaluation_time_sum: Duration::from_millis(5),
        ..Default::default()
    };
    assert!(controller.is_group_at_risk(&group));
    let limits = crate::test_support::TestLimits::new();
    assert_eq!(
        limits.ruler_max_independent_rule_evaluation_concurrency_per_tenant("user1"),
        0
    );
}
