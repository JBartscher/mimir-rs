use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::Request;
use mimir_common::block_on_for_tests;
use mimir_conformance::free_test_port;
use mimir_conformance::twin::{http_get, Impl};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use super::shared::{boot, http_get_json, stop};

const TENANT: &str = "tenant-a";

fn alertmanager_yaml(http: u16, grpc: u16, ml: u16, dir: &std::path::Path) -> String {
    format!(
        r#"target: alertmanager
multitenancy_enabled: true
usage_stats:
  enabled: false

server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc}
  log_level: warn

activity_tracker:
  filepath: ""

memberlist:
  node_name: am
  bind_addr: [127.0.0.1]
  bind_port: {ml}
  advertise_addr: 127.0.0.1
  advertise_port: {ml}

alertmanager:
  data_dir: {data}
  external_url: http://127.0.0.1:{http}/alertmanager
  poll_interval: 1s
  sharding_ring:
    replication_factor: 1
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory

alertmanager_storage:
  backend: filesystem
  filesystem:
    dir: {storage}
"#,
        data = dir.join("data-alertmanager").display(),
        storage = dir.join("am-storage").display(),
    )
}

#[derive(Clone, Debug)]
struct CapturedWebhook {
    body: Value,
}

#[derive(Clone, Default)]
struct WebhookCapture {
    inner: Arc<Mutex<Vec<CapturedWebhook>>>,
}

impl WebhookCapture {
    async fn snapshot(&self) -> Vec<CapturedWebhook> {
        self.inner.lock().await.clone()
    }
}

async fn start_webhook_server() -> (u16, WebhookCapture) {
    let capture = WebhookCapture::default();
    let state = capture.clone();
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |req: Request<Body>| {
            let state = state.clone();
            async move {
                let bytes = axum::body::to_bytes(req.into_body(), usize::MAX)
                    .await
                    .unwrap_or_default();
                let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                state.inner.lock().await.push(CapturedWebhook { body });
                "ok"
            }
        }),
    );
    let port = free_test_port();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (port, capture)
}

fn config_body(webhook_url: &str) -> Vec<u8> {
    let config = format!(
        r#"route:
  receiver: webhook
  group_by: [alertname]
  group_wait: 1s
  group_interval: 1s
  repeat_interval: 1h
receivers:
  - name: webhook
    webhook_configs:
      - url: {webhook_url}
        send_resolved: true
"#
    );
    serde_json::to_vec(&json!({
        "template_files": {},
        "alertmanager_config": config,
    }))
    .unwrap()
}

async fn upload_config(client: &reqwest::Client, http: u16, webhook_url: &str) {
    let (code, _, body) = super::shared::http_post_bytes(
        client,
        http,
        "/api/v1/alerts",
        TENANT,
        config_body(webhook_url),
        &[("Content-Type", "application/yaml")],
    )
    .await;
    assert_eq!(code, 201, "upload config: {body}");
}

async fn api_get(client: &reqwest::Client, http: u16, path: &str) -> (u16, String) {
    http_get_json(client, http, path, Some(TENANT)).await
}

async fn post_alerts(client: &reqwest::Client, http: u16, alerts: Value) -> (u16, String) {
    super::shared::http_post_bytes(
        client,
        http,
        "/alertmanager/api/v2/alerts",
        TENANT,
        serde_json::to_vec(&alerts).unwrap(),
        &[("Content-Type", "application/json")],
    )
    .await
    .pipe_body()
}

trait PipeBody {
    fn pipe_body(self) -> (u16, String);
}

impl PipeBody for (u16, reqwest::header::HeaderMap, String) {
    fn pipe_body(self) -> (u16, String) {
        (self.0, self.2)
    }
}

async fn post_silence(client: &reqwest::Client, http: u16, silence: Value) -> (u16, Value) {
    let (code, _, body) = super::shared::http_post_bytes(
        client,
        http,
        "/alertmanager/api/v2/silences",
        TENANT,
        serde_json::to_vec(&silence).unwrap(),
        &[("Content-Type", "application/json")],
    )
    .await;
    let json = serde_json::from_str(&body).unwrap_or(Value::Null);
    (code, json)
}

async fn wait_alert_active(client: &reqwest::Client, http: u16, alertname: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (code, body) = api_get(client, http, "/alertmanager/api/v2/alerts").await;
        assert_eq!(code, 200, "list alerts: {body}");
        let alerts: Value = serde_json::from_str(&body).unwrap();
        if let Some(alert) = alerts.as_array().and_then(|alerts| {
            alerts
                .iter()
                .find(|a| a["labels"]["alertname"] == alertname)
        }) {
            return alert.clone();
        }
        assert!(
            Instant::now() < deadline,
            "alert {alertname} never appeared: {body}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_webhook(capture: &WebhookCapture, predicate: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let hooks = capture.snapshot().await;
        if let Some(hook) = hooks.iter().find(|hook| predicate(&hook.body)) {
            return hook.body.clone();
        }
        assert!(
            Instant::now() < deadline,
            "webhook never delivered: {hooks:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn check_alertmanager(which: Impl, dir: &std::path::Path) {
    let (webhook_port, capture) = start_webhook_server().await;
    let http = free_test_port();
    let grpc = free_test_port();
    let ml = free_test_port();
    let yaml = alertmanager_yaml(http, grpc, ml, dir);
    let (proc, client) = boot(
        which,
        "alertmanager",
        dir,
        &yaml,
        http,
        Duration::from_secs(60),
    )
    .await;

    upload_config(
        &client,
        http,
        &format!("http://127.0.0.1:{webhook_port}/hook"),
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (code, _) = api_get(&client, http, "/alertmanager/api/v2/status").await;
        if code == 200 {
            break;
        }
        assert!(Instant::now() < deadline, "alertmanager never became ready");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let (code, body) = post_alerts(
        &client,
        http,
        json!([{
            "labels": {"alertname": "HardcoreAlert", "severity": "critical", "job": "twin"},
            "annotations": {"summary": "hardcore"},
            "startsAt": chrono::Utc::now().to_rfc3339(),
        }]),
    )
    .await;
    assert_eq!(code, 200, "{} post alerts: {body}", which.name());

    let alert = wait_alert_active(&client, http, "HardcoreAlert").await;
    assert_eq!(alert["status"]["state"], "active");
    assert_eq!(alert["labels"]["severity"], "critical");

    let firing = wait_webhook(&capture, |body| {
        body["status"] == "firing"
            && body["alerts"].as_array().is_some_and(|alerts| {
                alerts
                    .iter()
                    .any(|a| a["labels"]["alertname"] == "HardcoreAlert")
            })
    })
    .await;
    assert_eq!(firing["version"], "4", "{}", firing);
    assert_eq!(firing["alerts"][0]["status"], "firing");

    let now = chrono::Utc::now();
    let (code, silence) = post_silence(
        &client,
        http,
        json!({
            "matchers": [
                {"name": "alertname", "value": "HardcoreAlert", "isRegex": false, "isEqual": true}
            ],
            "startsAt": (now - chrono::Duration::minutes(1)).to_rfc3339(),
            "endsAt": (now + chrono::Duration::hours(1)).to_rfc3339(),
            "createdBy": "hardcore",
            "comment": "silence test"
        }),
    )
    .await;
    assert_eq!(code, 200, "{} create silence: {silence}", which.name());
    let silence_id = silence["silenceID"].as_str().unwrap().to_string();
    assert!(!silence_id.is_empty(), "{}", silence);

    let (code, body) = api_get(&client, http, "/alertmanager/api/v2/silences").await;
    assert_eq!(code, 200, "{} list silences: {body}", which.name());
    let silences: Value = serde_json::from_str(&body).unwrap();
    let stored = silences
        .as_array()
        .and_then(|items| items.iter().find(|s| s["id"] == silence_id.as_str()))
        .unwrap_or_else(|| panic!("{} silence {silence_id} missing: {body}", which.name()));
    assert_eq!(stored["status"]["state"], "active");
    assert_eq!(stored["comment"], "silence test");

    let silenced = wait_alert_active(&client, http, "HardcoreAlert").await;
    assert_eq!(silenced["status"]["state"], "suppressed");
    assert_eq!(
        silenced["status"]["silencedBy"]
            .as_array()
            .map(|ids| ids.len())
            .unwrap_or(0),
        1
    );

    let (code, body) = post_alerts(
        &client,
        http,
        json!([{
            "labels": {"alertname": "HardcoreResolved", "severity": "warning", "job": "twin"},
            "annotations": {"summary": "resolved"},
            "startsAt": chrono::Utc::now().to_rfc3339(),
            "endsAt": (chrono::Utc::now() + chrono::Duration::seconds(6)).to_rfc3339(),
        }]),
    )
    .await;
    assert_eq!(code, 200, "{} post short-lived alert: {body}", which.name());

    let resolved = wait_webhook(&capture, |body| {
        body["status"] == "resolved"
            && body["alerts"].as_array().is_some_and(|alerts| {
                alerts
                    .iter()
                    .any(|a| a["labels"]["alertname"] == "HardcoreResolved")
            })
    })
    .await;
    assert_eq!(resolved["alerts"][0]["status"], "resolved");

    let (code, _, _) = http_get(&client, http, "/ready", false).await.unwrap();
    assert_eq!(code, 200);
    stop(proc).await;
}

#[test]
fn suite4_alertmanager_delivery_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        for which in [Impl::Go, Impl::Rust] {
            let dir = tmp.path().join(which.name());
            std::fs::create_dir_all(&dir).unwrap();
            check_alertmanager(which, &dir).await;
        }
    });
}
