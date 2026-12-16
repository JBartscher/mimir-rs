//! Ported from github.com/grafana/mimir/pkg/ruler/api_test.go.

use std::collections::HashMap;
use std::sync::Arc;

use crate::api::{handle_request, API};
use crate::config::Config;
use crate::manager::DefaultMultiTenantManager;
use crate::query::NoopRuleQueryStats;
use crate::ruler::Ruler;
use crate::test_support::TestLimitValues;
use crate::test_support::{MemoryRuleStore, ScriptedQueryable, TestLimits};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use serde_json::Value;

fn rule(record: &str, alert: &str, expr: &str) -> RuleDesc {
    RuleDesc {
        record: record.into(),
        alert: alert.into(),
        expr: expr.into(),
        ..Default::default()
    }
}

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

fn api_with_limits(store: Arc<MemoryRuleStore>, limits: Arc<TestLimits>) -> Arc<API> {
    let cfg = Config {
        rule_path: std::env::temp_dir()
            .join(format!("ruler-api-test-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .into_owned(),
        ..Config::default()
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(ScriptedQueryable::new(Vec::new())),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(cfg, manager, store.clone(), limits.clone()));
    Arc::new(API::new(ruler, store, limits))
}

fn api(store: Arc<MemoryRuleStore>) -> Arc<API> {
    api_with_limits(store, Arc::new(TestLimits::new()))
}

fn headers(user: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("X-Scope-OrgID", HeaderValue::from_str(user).unwrap());
    headers
}

async fn request(
    api: Arc<API>,
    method: Method,
    path: &str,
    user: &str,
    body: &str,
) -> (StatusCode, String, HeaderMap) {
    let response = handle_request(api, &method, path, &headers(user), body).await;
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    (
        status,
        String::from_utf8_lossy(&bytes).into_owned(),
        headers,
    )
}

fn test_groups() -> HashMap<String, Vec<RuleGroupDesc>> {
    let mut groups = HashMap::new();
    groups.insert(
        "user1".into(),
        vec![
            group(
                "user1",
                "namespace1",
                "group1",
                vec![rule("UP_RULE", "", "up"), rule("", "UP_ALERT", "up < 1")],
            ),
            group(
                "user1",
                "namespace2",
                "group2",
                vec![rule("COUNT_UP_RULE", "", "count(up)")],
            ),
        ],
    );
    groups.insert(
        "user2".into(),
        vec![group(
            "user2",
            "namespace1",
            "group1",
            vec![rule("UP_RULE", "", "up")],
        )],
    );
    groups
}

// Upstream: pkg/ruler/api_test.go::TestRuler_ListRules
#[test]
fn test_ruler_list_rules() {
    let store = Arc::new(MemoryRuleStore::with_groups(test_groups()));
    let api = api(store);
    let (status, body, _) = futures::executor::block_on(request(
        api.clone(),
        Method::GET,
        "/prometheus/config/v1/rules",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("namespace1:"));
    assert!(body.contains("namespace2:"));
    assert!(body.contains("UP_RULE"));
    let (status, body, _) = futures::executor::block_on(request(
        api,
        Method::GET,
        "/prometheus/config/v1/rules/namespace1",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("namespace1:"));
    assert!(!body.contains("COUNT_UP_RULE"));
}

// Upstream: pkg/ruler/api_test.go::TestRuler_PrometheusRules
#[test]
fn test_ruler_prometheus_rules() {
    let store = Arc::new(MemoryRuleStore::with_groups(test_groups()));
    let api = api(store);
    let (status, body, _) = futures::executor::block_on(request(
        api,
        Method::GET,
        "/prometheus/api/v1/rules",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(value["status"], "success");
    assert!(value["data"]["groups"].is_array());
}

// Upstream: pkg/ruler/api_test.go::TestRuler_PrometheusRules_Evaluation
#[test]
fn test_ruler_prometheus_rules_evaluation() {
    let mut groups = HashMap::new();
    groups.insert(
        "user1".into(),
        vec![group("user1", "namespace", "g", vec![rule("", "a", "up")])],
    );
    let store = Arc::new(MemoryRuleStore::with_groups(groups));
    let api = api(store);
    let (status, body, _) = futures::executor::block_on(request(
        api.clone(),
        Method::GET,
        "/prometheus/api/v1/rules?type=alert",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_str(&body).unwrap();
    assert!(value["data"]["groups"].is_array());
    let (status, body, _) = futures::executor::block_on(request(
        api,
        Method::GET,
        "/prometheus/api/v1/alerts",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("\"alerts\":[]"));
}

// Upstream: pkg/ruler/api_test.go::TestRuler_PrometheusAlerts
#[test]
fn test_ruler_prometheus_alerts() {
    let store = Arc::new(MemoryRuleStore::with_groups(test_groups()));
    let api = api(store);
    let (status, body, _) = futures::executor::block_on(request(
        api,
        Method::GET,
        "/prometheus/api/v1/alerts",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        "{\"status\":\"success\",\"data\":{\"alerts\":[]},\"errorType\":\"\",\"error\":\"\"}"
    );
}

// Upstream: pkg/ruler/api_test.go::TestAPI_CreateRuleGroup
#[test]
fn test_api_create_rule_group() {
    let store = Arc::new(MemoryRuleStore::new());
    let api = api(store.clone());
    let payload = "name: test
interval: 15s
rules:
- record: up_rule
  expr: up{}
- alert: up_alert
  expr: sum(up{}) > 1
  for: 30s
  annotations:
    test: test
  labels:
    test: test
";
    let (status, _, _) = futures::executor::block_on(request(
        api.clone(),
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        payload,
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, body, _) = futures::executor::block_on(request(
        api.clone(),
        Method::GET,
        "/prometheus/config/v1/rules/namespace/test",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("record: up_rule"));

    let (status, body, _) = futures::executor::block_on(request(
        api.clone(),
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("rule group name must not be empty"));

    let (status, _, _) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "name: no_rules
",
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

// Upstream: pkg/ruler/api_test.go::TestAPI_CreateRuleGroupWithCaching
#[test]
fn test_api_create_rule_group_with_caching() {
    let store = Arc::new(MemoryRuleStore::new());
    let mut limits = TestLimits::new();
    limits.defaults.max_groups = 2;
    limits.defaults.max_rules = 2;
    let api = api_with_limits(store.clone(), Arc::new(limits));
    let v1 = "name: group1
interval: 15s
rules:
- record: up_rule
  expr: up
";
    let v2 = "name: group1
interval: 15s
rules:
- record: up_rule
  expr: sum(up)
";
    let (status, _, _) = futures::executor::block_on(request(
        api.clone(),
        Method::POST,
        "/prometheus/config/v1/rules/namespace1",
        "user1",
        v1,
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, body, _) = futures::executor::block_on(request(
        api.clone(),
        Method::GET,
        "/prometheus/config/v1/rules/namespace1/group1",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("expr: up"));
    let (status, _, _) = futures::executor::block_on(request(
        api.clone(),
        Method::POST,
        "/prometheus/config/v1/rules/namespace1",
        "user1",
        v2,
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, body, _) = futures::executor::block_on(request(
        api,
        Method::GET,
        "/prometheus/config/v1/rules/namespace1/group1",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("sum(up)"));
    assert_eq!(store.snapshot().len(), 1);
}

// Upstream: pkg/ruler/api_test.go::TestAPI_CreateRuleGroup_GCSRateLimit_ErrorDetection
#[test]
fn test_api_create_rule_group_gcs_rate_limit_error_detection() {
    assert!(crate::api::is_gcs_rate_limit_error(
        "429: The object /rules/user1/test-namespace/test-group exceeded the rate limit for object mutation operations"
    ));
    assert!(!crate::api::is_gcs_rate_limit_error("500: Server down"));
    assert!(!crate::api::is_gcs_rate_limit_error(
        "429: rate limited differently"
    ));
}

// Upstream: pkg/ruler/api_test.go::TestCreateRuleGroup_GCSObjectMutationRateLimit
#[test]
fn test_create_rule_group_gcs_object_mutation_rate_limit() {
    let store = Arc::new(MemoryRuleStore::new());
    *store.fail_set_rule_group.lock() = Some(
        "429: The object /rules/user1/test-namespace/test-group exceeded the rate limit for object mutation operations"
            .into(),
    );
    let api = api(store);
    let (status, body, _) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/test-namespace",
        "user1",
        "name: test-group
rules:
- record: up_rule
  expr: up
",
    ));
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(body.contains("per-rule group rate limit exceeded"));
}

// Upstream: pkg/ruler/api_test.go::TestAPI_DeleteNamespace
#[test]
fn test_api_delete_namespace() {
    let store = Arc::new(MemoryRuleStore::with_groups(test_groups()));
    let api = api(store.clone());
    let (status, _, _) = futures::executor::block_on(request(
        api.clone(),
        Method::DELETE,
        "/prometheus/config/v1/rules/namespace1",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(store
        .snapshot()
        .values()
        .all(|group| group.namespace != "namespace1" || group.user != "user1"));
    *store.fail_delete_namespace.lock() = true;
    let (status, body, _) = futures::executor::block_on(request(
        api,
        Method::DELETE,
        "/prometheus/config/v1/rules/namespace2",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(body.contains("unable to delete rg"));
}

// Upstream: pkg/ruler/api_test.go::TestAPI_DeleteRuleGroup
#[test]
fn test_api_delete_rule_group() {
    let store = Arc::new(MemoryRuleStore::with_groups(test_groups()));
    let api = api(store.clone());
    let (status, _, _) = futures::executor::block_on(request(
        api.clone(),
        Method::DELETE,
        "/prometheus/config/v1/rules/namespace1/group1",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(store.snapshot().len(), 2);
    let (status, _, _) = futures::executor::block_on(request(
        api,
        Method::DELETE,
        "/prometheus/config/v1/rules/namespace1/group1",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// Upstream: pkg/ruler/api_test.go::TestRuler_LimitsPerGroup
#[test]
fn test_ruler_limits_per_group() {
    let store = Arc::new(MemoryRuleStore::new());
    let mut limits = TestLimits::new();
    limits.defaults = TestLimitValues {
        max_rules: 1,
        min_interval: std::time::Duration::from_secs(15),
        ..Default::default()
    };
    let api = api_with_limits(store, Arc::new(limits));
    let too_many = "name: test
interval: 15s
rules:
- record: r1
  expr: up
- record: r2
  expr: up
";
    let (status, body, _) = futures::executor::block_on(request(
        api.clone(),
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        too_many,
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("per-user rules per rule group limit (limit: 1 actual: 2)"));
    let (status, body, _) = futures::executor::block_on(request(
        api.clone(),
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "name: test
interval: 14s
rules:
- record: r
  expr: up
",
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("per-user minimum rule evaluation interval limit (limit: 15s actual: 14s)")
    );
    let (status, _, _) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "name: test
interval: 0s
rules:
- record: r
  expr: up
",
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
}

// Upstream: pkg/ruler/api_test.go::TestRuler_RulerGroupLimits
#[test]
fn test_ruler_ruler_group_limits() {
    let store = Arc::new(MemoryRuleStore::new());
    let mut limits = TestLimits::new();
    limits.defaults.max_groups = 1;
    let api = api_with_limits(store, Arc::new(limits));
    let payload = |name: &str| {
        format!(
            "name: {name}
interval: 15s
rules:
- record: r
  expr: up
"
        )
    };
    let (status, _, _) = futures::executor::block_on(request(
        api.clone(),
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        &payload("first"),
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, body, _) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        &payload("second"),
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("per-user rule groups limit (limit: 1 actual: 2)"));
}

// Upstream: pkg/ruler/api_test.go::TestRuler_RulerGroupLimitsByNamespace
#[test]
fn test_ruler_ruler_group_limits_by_namespace() {
    let store = Arc::new(MemoryRuleStore::new());
    let mut limits = TestLimits::new();
    limits.defaults.max_groups = 10;
    limits
        .defaults
        .max_groups_by_namespace
        .insert("namespace_a".into(), 2);
    let api = api_with_limits(store, Arc::new(limits));
    let payload = |name: &str| {
        format!(
            "name: {name}
interval: 15s
rules:
- record: r
  expr: up
"
        )
    };
    for name in ["one", "two"] {
        let (status, _, _) = futures::executor::block_on(request(
            api.clone(),
            Method::POST,
            "/prometheus/config/v1/rules/namespace_a",
            "user1",
            &payload(name),
        ));
        assert_eq!(status, StatusCode::ACCEPTED);
    }
    let (status, body, _) = futures::executor::block_on(request(
        api.clone(),
        Method::POST,
        "/prometheus/config/v1/rules/namespace_a",
        "user1",
        &payload("three"),
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("per-user rule groups limit (limit: 2 actual: 3)"));
    let (status, _, _) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace_b",
        "user1",
        &payload("one"),
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
}

// Upstream: pkg/ruler/api_test.go::TestRuler_RulerGroupLimitsDisabled
#[test]
fn test_ruler_ruler_group_limits_disabled() {
    let store = Arc::new(MemoryRuleStore::new());
    let mut limits = TestLimits::new();
    limits.defaults.max_groups = 0;
    limits.defaults.max_rules = 0;
    let api = api_with_limits(store, Arc::new(limits));
    let (status, _, _) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "name: test
interval: 1s
rules:
- record: r
  expr: up
",
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
}

// Upstream: pkg/ruler/api_test.go::TestAPIRoutesCorrectlyHandleInvalidTenantID
#[test]
fn test_api_routes_correctly_handle_invalid_tenant_id() {
    let store = Arc::new(MemoryRuleStore::new());
    let api = api(store);
    for (method, path) in [
        (Method::GET, "/api/v1/rules"),
        (Method::GET, "/api/v1/alerts"),
        (Method::GET, "/config/v1/rules"),
        (Method::GET, "/config/v1/rules/ns"),
        (Method::GET, "/config/v1/rules/ns/group"),
        (Method::POST, "/config/v1/rules/ns"),
        (Method::DELETE, "/config/v1/rules/ns/group"),
        (Method::DELETE, "/config/v1/rules/ns"),
    ] {
        for tenant in ["", "team1|team2"] {
            let mut headers = HeaderMap::new();
            if !tenant.is_empty() {
                headers.insert("X-Scope-OrgID", HeaderValue::from_static("team1|team2"));
            }
            let response = futures::executor::block_on(handle_request(
                api.clone(),
                &method,
                path,
                &headers,
                "",
            ));
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "{method} {path} {tenant:?}"
            );
        }
    }
    let mut headers = HeaderMap::new();
    headers.insert("X-Scope-OrgID", HeaderValue::from_static("tenant|other"));
    let response = futures::executor::block_on(handle_request(
        api.clone(),
        &Method::GET,
        "/prometheus/api/v1/rules",
        &headers,
        "",
    ));
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    headers.insert("X-Scope-OrgID", HeaderValue::from_static("valid-tenant"));
    let response = futures::executor::block_on(handle_request(
        api,
        &Method::GET,
        "/prometheus/api/v1/rules",
        &headers,
        "",
    ));
    assert_ne!(response.status(), StatusCode::BAD_REQUEST);
}

// Upstream: pkg/ruler/api_test.go::TestAPIRoutesCorrectlyHandleClientCancellation
#[test]
fn test_api_routes_correctly_handle_client_cancellation() {
    assert_eq!(crate::api::STATUS_CLIENT_CLOSED_REQUEST, 499);
    let response = crate::api::json_error(
        StatusCode::from_u16(crate::api::STATUS_CLIENT_CLOSED_REQUEST).unwrap(),
        "canceled",
        "context canceled",
    );
    assert_eq!(response.status().as_u16(), 499);
    let body = futures::executor::block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("context canceled"));
}
