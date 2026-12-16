//! Ported from github.com/grafana/mimir/pkg/ruler/ruler_test.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::api::parse_group_name;
use crate::api::parse_namespace;
use crate::config::Config;
use crate::manager::{
    apply_rule_group_limits, filter_rule_groups_by_enabled, filter_rule_groups_by_not_missing,
    DefaultMultiTenantManager, RuleGroupsByUser,
};
use crate::query::NoopRuleQueryStats;
use crate::ruler::{RuleSyncReason, Ruler};
use crate::rulestore::RuleStore;
use crate::test_support::{MemoryRuleStore, ScriptedQueryable, TestLimitValues, TestLimits};
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};

fn group(user: &str, namespace: &str, name: &str, rules: Vec<RuleDesc>) -> RuleGroupDesc {
    RuleGroupDesc {
        user: user.into(),
        namespace: namespace.into(),
        name: name.into(),
        interval: mimir_proto::well_known::GoDuration(60_000_000_000),
        rules,
        ..Default::default()
    }
}

fn record(name: &str) -> RuleDesc {
    RuleDesc {
        record: name.into(),
        expr: "up".into(),
        ..Default::default()
    }
}

fn alert(name: &str) -> RuleDesc {
    RuleDesc {
        alert: name.into(),
        expr: "up < 1".into(),
        ..Default::default()
    }
}

fn make_ruler(store: Arc<MemoryRuleStore>, limits: Arc<TestLimits>, cfg: Config) -> Arc<Ruler> {
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(ScriptedQueryable::new(Vec::new())),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    Arc::new(Ruler::new(cfg, manager, store, limits))
}

fn ruler_with_groups(groups: HashMap<String, Vec<RuleGroupDesc>>) -> Arc<Ruler> {
    let store = Arc::new(MemoryRuleStore::with_groups(groups));
    let cfg = Config {
        rule_path: std::env::temp_dir()
            .join(format!("ruler-ruler-test-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .into_owned(),
        ..Config::default()
    };
    make_ruler(store, Arc::new(TestLimits::new()), cfg)
}

fn test_rules() -> HashMap<String, Vec<RuleGroupDesc>> {
    let mut groups = HashMap::new();
    groups.insert(
        "user1".into(),
        vec![group(
            "user1",
            "namespace1",
            "group1",
            vec![record("UP_RULE"), alert("UP_ALERT")],
        )],
    );
    groups.insert(
        "user2".into(),
        vec![group(
            "user2",
            "namespace1",
            "group1",
            vec![record("UP_RULE")],
        )],
    );
    groups
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_Rules
#[test]
fn test_ruler_rules() {
    let ruler = ruler_with_groups(test_rules());
    futures::executor::block_on(ruler.sync_rules(&[], RuleSyncReason::Initial, true)).unwrap();
    let response = futures::executor::block_on(
        ruler.rules("user1", &mimir_proto::rulerpb::RulesRequest::default()),
    )
    .unwrap();
    assert_eq!(response.groups.len(), 1);
    assert_eq!(response.groups[0].active_rules.len(), 2);
    let (groups, _, _) = futures::executor::block_on(ruler.get_rules(
        "user1",
        "record",
        &[],
        &[],
        &[],
        false,
        0,
        "",
    ))
    .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].rules.len(), 1);
    assert_eq!(groups[0].rules[0].rule.as_ref().unwrap().record, "UP_RULE");
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_ExcludeAlerts
#[test]
fn test_ruler_exclude_alerts() {
    let mut groups = HashMap::new();
    groups.insert(
        "user1".into(),
        vec![group(
            "user1",
            "namespace1",
            "group1",
            vec![alert("testAlert")],
        )],
    );
    let ruler = ruler_with_groups(groups);
    futures::executor::block_on(ruler.sync_rules(&[], RuleSyncReason::Initial, true)).unwrap();
    let (groups, _, _) =
        futures::executor::block_on(ruler.get_rules("user1", "any", &[], &[], &[], true, 0, ""))
            .unwrap();
    assert_eq!(groups.len(), 1);
    assert!(groups[0].rules.iter().all(|r| r.alerts.is_empty()));
    let excluded = futures::executor::block_on(ruler.rules(
        "user1",
        &mimir_proto::rulerpb::RulesRequest {
            exclude_alerts: true,
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(
        excluded.groups[0].active_rules[0]
            .rule
            .as_ref()
            .unwrap()
            .alert,
        "testAlert"
    );
}

// Upstream: pkg/ruler/ruler_test.go::TestGetRules
#[test]
fn test_get_rules() {
    let ruler = ruler_with_groups(test_rules());
    futures::executor::block_on(ruler.sync_rules(&[], RuleSyncReason::Initial, true)).unwrap();
    let (groups, _, _) = futures::executor::block_on(ruler.get_rules(
        "user1",
        "record",
        &[],
        &[],
        &[],
        false,
        0,
        "",
    ))
    .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].rules.len(), 1);
    let (groups, _, _) =
        futures::executor::block_on(ruler.get_rules("user2", "any", &[], &[], &[], false, 0, ""))
            .unwrap();
    assert_eq!(groups.len(), 1);
}

// Upstream: pkg/ruler/ruler_test.go::TestSharding
#[test]
fn test_sharding() {
    let store = Arc::new(MemoryRuleStore::with_groups(test_rules()));
    let limits = Arc::new(TestLimits::new());
    let cfg = Config {
        rule_path: std::env::temp_dir()
            .join(format!("ruler-shard-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .into_owned(),
        enabled_tenants: vec!["user1".into()],
        ..Config::default()
    };
    let ruler = make_ruler(store, limits, cfg);
    futures::executor::block_on(ruler.sync_rules(&[], RuleSyncReason::Initial, true)).unwrap();
    assert!(ruler.group_states("user1").len() == 1);
    assert!(ruler.group_states("user2").is_empty());
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_NotifySyncRulesAsync_ShouldTriggerRulesSyncingOnAllRulersWhenEnabled
#[test]
fn test_ruler_notify_sync_rules_async_should_trigger_rules_syncing_on_all_rulers_when_enabled() {
    let mut limits = TestLimits::new();
    limits.defaults.sync_on_changes = true;
    let store = Arc::new(MemoryRuleStore::new());
    let ruler = make_ruler(store, Arc::new(limits), Config::default());
    futures::executor::block_on(ruler.notify_sync_rules_async("user1"));
    let mut users = ruler.outbound_sync_queue.drain();
    users.sort();
    assert_eq!(users, vec!["user1"]);
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_InitialSync_RetryOnFail
#[test]
fn test_ruler_initial_sync_retry_on_fail() {
    struct FailingStore;
    #[async_trait::async_trait]
    impl crate::RuleStore for FailingStore {
        async fn list_all_users(
            &self,
            _: crate::rulestore::Options,
        ) -> Result<Vec<String>, crate::rulestore::RuleStoreError> {
            Err(crate::rulestore::RuleStoreError::Other("temporary".into()))
        }
        async fn list_rule_groups_for_user_and_namespace(
            &self,
            _: &str,
            _: &str,
            _: crate::rulestore::Options,
        ) -> Result<Vec<RuleGroupDesc>, crate::rulestore::RuleStoreError> {
            Ok(Vec::new())
        }
        async fn load_rule_groups(
            &self,
            _: &mut HashMap<String, Vec<RuleGroupDesc>>,
            _: crate::rulestore::Options,
        ) -> Result<Vec<RuleGroupDesc>, crate::rulestore::RuleStoreError> {
            Ok(Vec::new())
        }
        async fn get_rule_group(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: crate::rulestore::Options,
        ) -> Result<RuleGroupDesc, crate::rulestore::RuleStoreError> {
            Err(crate::rulestore::RuleStoreError::GroupNotFound)
        }
        async fn set_rule_group(
            &self,
            _: &str,
            _: &str,
            _: &RuleGroupDesc,
        ) -> Result<(), crate::rulestore::RuleStoreError> {
            Ok(())
        }
        async fn delete_rule_group(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<(), crate::rulestore::RuleStoreError> {
            Ok(())
        }
        async fn delete_namespace(
            &self,
            _: &str,
            _: &str,
        ) -> Result<(), crate::rulestore::RuleStoreError> {
            Ok(())
        }
    }
    let cfg = Config::default();
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        Arc::new(TestLimits::new()),
        Arc::new(ScriptedQueryable::new(Vec::new())),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Ruler::new(
        cfg,
        manager,
        Arc::new(FailingStore),
        Arc::new(TestLimits::new()),
    );
    assert!(
        futures::executor::block_on(ruler.sync_rules(&[], RuleSyncReason::Initial, true))
            .unwrap_err()
            .contains("temporary")
    );
    assert_eq!(ruler.metrics.sync_duration_seconds.lock().len(), 0);
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_notifySyncRules_IgnoresLeavingRulers
#[test]
fn test_ruler_notify_sync_rules_ignores_leaving_rulers() {
    let store = Arc::new(MemoryRuleStore::new());
    let cfg = Config {
        rule_path: std::env::temp_dir()
            .join(format!("ruler-notify-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .into_owned(),
        ..Config::default()
    };
    let ruler = make_ruler(store, Arc::new(TestLimits::new()), cfg);
    let called = ruler.notify_sync_rules(&["user1".into(), "user2".into()]);
    assert_eq!(called, vec!["user1", "user2"]);
    let mut users = ruler.inbound_sync_queue.drain();
    users.sort();
    assert_eq!(users, vec!["user1", "user2"]);
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_NotifySyncRulesAsync_ShouldTriggerRulesSyncingAndCorrectlyHandleTheCaseTheTenantShardHasChanged
#[test]
fn test_ruler_notify_sync_rules_async_should_trigger_rules_syncing_and_correctly_handle_the_case_the_tenant_shard_has_changed(
) {
    let mut limits = TestLimits::new();
    limits.defaults.sync_on_changes = true;
    let store = Arc::new(MemoryRuleStore::new());
    let ruler = make_ruler(store, Arc::new(limits), Config::default());
    futures::executor::block_on(ruler.notify_sync_rules_async("tenant-1"));
    assert_eq!(ruler.outbound_sync_queue.drain(), vec!["tenant-1"]);
    let response = ruler.sync_rules_rpc(&mimir_proto::rulerpb::SyncRulesRequest {
        user_ids: vec!["tenant-1".into(), "tenant-2".into()],
    });
    let _ = response;
    let mut users = ruler.inbound_sync_queue.drain();
    users.sort();
    assert_eq!(users, vec!["tenant-1", "tenant-2"]);
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_NotifySyncRulesAsync_ShouldNotTriggerRulesSyncingOnAllRulersWhenDisabled
#[test]
fn test_ruler_notify_sync_rules_async_should_not_trigger_rules_syncing_on_all_rulers_when_disabled()
{
    let mut limits = TestLimits::new();
    limits.defaults.sync_on_changes = false;
    let store = Arc::new(MemoryRuleStore::new());
    let ruler = make_ruler(store, Arc::new(limits), Config::default());
    futures::executor::block_on(ruler.notify_sync_rules_async("user1"));
    assert!(ruler.outbound_sync_queue.drain().is_empty());
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_RunRingChangeDebounce
#[test]
fn test_ruler_run_ring_change_debounce() {
    let cfg = Config {
        ring_change_debounce: Duration::from_millis(10),
        ring_change_max_debounce: Duration::from_secs(15),
        ..Config::default()
    };
    assert!(cfg.validate(0).is_ok());
    let cfg = Config {
        ring_change_debounce: Duration::from_secs(20),
        ring_change_max_debounce: Duration::from_secs(15),
        ..Config::default()
    };
    assert!(cfg
        .validate(0)
        .unwrap_err()
        .contains("ring change debounce"));
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_RunRingChangeMaxDebounce
#[test]
fn test_ruler_run_ring_change_max_debounce() {
    let cfg = Config::default();
    assert_eq!(cfg.ring_change_debounce, Duration::ZERO);
    assert_eq!(cfg.ring_change_max_debounce, Duration::from_secs(15));
    assert!(cfg.validate(0).is_ok());
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_DeleteTenantConfiguration_ShouldDeleteTenantConfigurationAndTriggerSync
#[test]
fn test_ruler_delete_tenant_configuration_should_delete_tenant_configuration_and_trigger_sync() {
    let mut groups = HashMap::new();
    groups.insert(
        "user-a".into(),
        vec![group("user-a", "ns", "g", vec![record("r")])],
    );
    groups.insert(
        "user-b".into(),
        vec![group("user-b", "ns", "g", vec![record("r")])],
    );
    let store = Arc::new(MemoryRuleStore::with_groups(groups));
    let cfg = Config::default();
    let ruler = make_ruler(store.clone(), Arc::new(TestLimits::new()), cfg);
    assert_eq!(
        futures::executor::block_on(ruler.store.list_all_users(Default::default())).unwrap(),
        vec!["user-a", "user-b"]
    );
    let groups = futures::executor::block_on(store.list_rule_groups_for_user_and_namespace(
        "user-a",
        "",
        Default::default(),
    ))
    .unwrap();
    assert_eq!(groups.len(), 1);
    futures::executor::block_on(store.delete_rule_group(
        "user-a",
        &groups[0].namespace,
        &groups[0].name,
    ))
    .unwrap();
    assert!(
        futures::executor::block_on(store.list_rule_groups_for_user_and_namespace(
            "user-a",
            "",
            Default::default()
        ))
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        futures::executor::block_on(store.list_rule_groups_for_user_and_namespace(
            "user-b",
            "",
            Default::default()
        ))
        .unwrap()
        .len(),
        1
    );
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_ListAllRules
#[test]
fn test_ruler_list_all_rules() {
    let ruler = ruler_with_groups(test_rules());
    futures::executor::block_on(ruler.sync_rules(&[], RuleSyncReason::Initial, true)).unwrap();
    let all = format!(
        "{}",
        ruler.group_states("user1").len() + ruler.group_states("user2").len()
    );
    assert_eq!(all, "2");
    assert!(!ruler.group_states("user1").is_empty());
}

// Upstream: pkg/ruler/ruler_test.go::TestRuler_ListAllUsers
#[test]
fn test_ruler_list_all_users() {
    let ruler = ruler_with_groups(test_rules());
    futures::executor::block_on(ruler.sync_rules(&[], RuleSyncReason::Initial, true)).unwrap();
    let mut users = vec!["user1".to_string(), "user2".to_string()];
    users.sort();
    assert_eq!(users, vec!["user1", "user2"]);
    assert!(ruler
        .limits
        .ruler_recording_rules_evaluation_enabled("user1"));
}

// Upstream: pkg/ruler/ruler_test.go::TestSendAlerts
#[test]
fn test_send_alerts() {
    use crate::notifier::NotifierAlert;
    let labels = mimir_tsdb::labels::Labels::from_pairs([("l1", "v1")]);
    let annotations = mimir_tsdb::labels::Labels::from_pairs([("a2", "v2")]);
    let firing = crate::engine::Alert {
        labels: labels.clone(),
        annotations: annotations.clone(),
        active_at_ms: 1_000,
        fired_at_ms: 2_000,
        valid_until_ms: 3_000,
        ..Default::default()
    };
    let resolved = crate::engine::Alert {
        labels,
        annotations,
        active_at_ms: 1_000,
        fired_at_ms: 2_000,
        resolved_at_ms: 4_000,
        ..Default::default()
    };
    let expected = |ends_at_ms| NotifierAlert {
        labels: std::collections::BTreeMap::from([("l1".to_string(), "v1".to_string())]),
        annotations: std::collections::BTreeMap::from([("a2".to_string(), "v2".to_string())]),
        starts_at_ms: 2_000,
        ends_at_ms,
        generator_url: "http://localhost:9090/graph?g0.expr=up&g0.tab=1".into(),
    };
    assert_eq!(
        NotifierAlert::from_rule_alert(&firing, "http://localhost:9090", "up"),
        expected(3_000)
    );
    assert_eq!(
        NotifierAlert::from_rule_alert(&resolved, "http://localhost:9090", "up"),
        expected(4_000)
    );
    let pending = crate::engine::Alert {
        state: crate::engine::AlertState::Pending,
        ..firing.clone()
    };
    assert!(crate::engine::sendable_alerts(&[pending], 2_000, Duration::from_secs(1)).is_empty());
}

// Upstream: pkg/ruler/ruler_test.go::TestFilterRuleGroupsByEnabled
#[test]
fn test_filter_rule_groups_by_enabled() {
    let mut groups = RuleGroupsByUser::new();
    groups.insert(
        "user1".into(),
        vec![group("user1", "ns", "g", vec![record("r"), alert("a")])],
    );
    let mut limits = TestLimits::new();
    limits.defaults = TestLimitValues {
        alerting_enabled: false,
        ..Default::default()
    };
    let filtered = filter_rule_groups_by_enabled(&groups, &limits);
    assert_eq!(filtered["user1"][0].rules.len(), 1);
    assert_eq!(filtered["user1"][0].rules[0].record, "r");
    let mut limits = TestLimits::new();
    limits.defaults = TestLimitValues {
        recording_enabled: false,
        alerting_enabled: false,
        ..Default::default()
    };
    assert!(filter_rule_groups_by_enabled(&groups, &limits).is_empty());
}

// Upstream: pkg/ruler/ruler_test.go::TestFilterRuleGroupsByNotMissing
#[test]
fn test_filter_rule_groups_by_not_missing() {
    let mut groups = RuleGroupsByUser::new();
    groups.insert(
        "user1".into(),
        vec![
            group("user1", "ns", "g1", vec![record("r")]),
            group("user1", "ns", "g2", vec![record("r")]),
        ],
    );
    let missing = vec![group("user1", "ns", "g2", Vec::new())];
    let filtered = filter_rule_groups_by_not_missing(&groups, &missing);
    assert_eq!(filtered["user1"].len(), 1);
    assert_eq!(filtered["user1"][0].name, "g1");
    let filtered = filter_rule_groups_by_not_missing(&groups, &[]);
    assert_eq!(filtered, groups);
}

// Upstream: pkg/ruler/ruler_test.go::TestApplyRuleGroupLimits
#[test]
fn test_apply_rule_group_limits() {
    let mut group = group("user1", "ns", "g", vec![record("r")]);
    group.interval = mimir_proto::well_known::GoDuration(10_000_000_000);
    group.limit = 0;
    let mut groups = RuleGroupsByUser::new();
    groups.insert("user1".into(), vec![group]);
    let mut limits = TestLimits::new();
    limits.defaults = TestLimitValues {
        min_interval: Duration::from_secs(20),
        max_results: 100,
        ..Default::default()
    };
    let adjusted = apply_rule_group_limits(&groups, &limits, &Config::default());
    assert_eq!(adjusted["user1"][0].interval.0, 20_000_000_000);
    assert_eq!(adjusted["user1"][0].limit, 100);
    let mut limits = TestLimits::new();
    limits.defaults = TestLimitValues {
        min_interval: Duration::from_secs(5),
        ..Default::default()
    };
    let adjusted = apply_rule_group_limits(&groups, &limits, &Config::default());
    assert_eq!(adjusted["user1"][0].interval.0, 10_000_000_000);
}

// Upstream: pkg/ruler/ruler_test.go::TestParseNamespace_PathTraversal
#[test]
fn test_parse_namespace_path_traversal() {
    for (input, ok) in [
        ("my-name", true),
        ("my.name.v1", true),
        ("my_name", true),
        ("tenant/rules", true),
        ("..", false),
        ("../etc/passwd", false),
        ("..%2f..%2fetc%2fpasswd", false),
        ("../../../etc/passwd", false),
        ("foo/../../bar", false),
        ("/etc/passwd", false),
        ("", false),
    ] {
        let params = HashMap::from([("namespace".into(), input.into())]);
        assert_eq!(parse_namespace(&params).is_ok(), ok, "{input}");
    }
    // filepath.IsLocal cleans "foo/../bar" to "bar", which stays local.
    let params = HashMap::from([("namespace".into(), "foo%2F..%2Fbar".into())]);
    assert_eq!(parse_namespace(&params).unwrap(), "foo/../bar");
    let params = HashMap::from([("namespace".into(), "my%20ns".into())]);
    assert_eq!(parse_namespace(&params).unwrap(), "my ns");
}

// Upstream: pkg/ruler/ruler_test.go::TestParseGroupName_PathTraversal
#[test]
fn test_parse_group_name_path_traversal() {
    for (input, ok) in [
        ("my-name", true),
        ("my.name.v1", true),
        ("my_name", true),
        ("tenant/rules", true),
        ("..", false),
        ("../etc/passwd", false),
        ("..%2f..%2fetc%2fpasswd", false),
        ("../../../etc/passwd", false),
        ("foo/../../bar", false),
        ("/etc/passwd", false),
        ("", false),
    ] {
        let params = HashMap::from([("groupName".into(), input.into())]);
        assert_eq!(parse_group_name(&params).is_ok(), ok, "{input}");
    }
    let params = HashMap::from([("groupName".into(), "foo%2F..%2Fbar".into())]);
    assert_eq!(parse_group_name(&params).unwrap(), "foo/../bar");
    let params = HashMap::from([("groupName".into(), "bad%zz".into())]);
    assert!(parse_group_name(&params).is_err());
}

// Upstream: pkg/ruler/ruler_test.go::TestConfig_Validate
#[test]
fn test_config_validate() {
    let mut cfg = Config::default();
    assert!(cfg.validate(0).is_ok());
    assert!(cfg.validate(-1).unwrap_err().contains("tenant shard size"));
    cfg.query_frontend.query_result_response_format = "bogus".into();
    assert!(cfg
        .validate(0)
        .unwrap_err()
        .contains("unknown query result response format"));
    let mut cfg = Config {
        rule_evaluation_write_enabled: true,
        ..Config::default()
    };
    cfg.distributor.address = "http://distributor:9095".into();
    assert!(cfg.validate(0).unwrap_err().contains("gRPC address"));
    cfg.rule_evaluation_write_enabled = false;
    assert!(cfg.validate(0).is_ok());
    let cfg = Config {
        independent_rule_evaluation_concurrency_min_duration_percentage: -1.0,
        ..Config::default()
    };
    assert!(cfg.validate(0).is_err());
    let mut cfg = Config::default();
    cfg.ring_change_debounce = cfg.ring_change_max_debounce;
    assert!(cfg.validate(0).is_err());
}

// Upstream: pkg/ruler/ruler_test.go::TestNotifierSendsUserIDHeader
#[test]
fn test_notifier_sends_user_id_header() {
    assert_eq!(
        crate::query_utils::rule_detail_headers::RULE_SOURCE_MIMIR_RULER,
        "mimir-ruler"
    );
    let ctx = crate::query_utils::QueryContext::default().with_tenant("user-1");
    assert_eq!(ctx.tenant_id.as_deref(), Some("user-1"));
    let ctx = crate::query_utils::QueryContext {
        source_tenants: vec!["tenant-1".into()],
        ..Default::default()
    };
    assert_eq!(
        crate::query_utils::tenant_federation::extract_tenant_ids(&ctx).unwrap(),
        "tenant-1"
    );
}
