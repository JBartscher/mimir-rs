#![allow(clippy::unwrap_used)]
//! Wave 4 Track all-targets Tier-2 conformance: boot the unmodified Go mimir and the Rust port
//! side by side for the three targets that complete the monolithic -target=all stack:
//!
//! - -target=querier: the standalone query path (instant/range PromQL, labels, series).
//! - -target=ruler: live rule CRUD (POST/GET/DELETE /prometheus/config/v1/rules/{ns} plus
//!   /prometheus/api/v1/{rules,alerts}).
//! - -target=all: the full stack. Push -> PromQL -> upload a recording + alerting rule ->
//!   verify the recording output series and that the alert is delivered to the Alertmanager
//!   (/alertmanager/api/v2/alerts), plus /services, /ready and /metrics parity.
//!
//! Every test uses isolated loopback ports from mimir_conformance::free_test_port() and
//! compares observable HTTP state. Dynamic timestamps, ports, fingerprints and process-specific
//! ids are normalized before comparison.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use mimir_common::block_on_for_tests;
use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_conformance::free_test_port;
use mimir_conformance::twin::{http_get, start_mimir, wait_ready, Impl, Proc};
use mimir_proto::cortexpb;
use mimir_proto::prost::Message as _;
use serde_json::Value;

const BOTH: [Impl; 2] = [Impl::Go, Impl::Rust];

#[derive(Clone, Copy)]
struct Ports {
    http: u16,
    grpc: u16,
    memberlist: u16,
}

fn ports() -> Ports {
    Ports {
        http: free_test_port(),
        grpc: free_test_port(),
        memberlist: free_test_port(),
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

fn base(target: &str, p: &Ports) -> String {
    format!(
        r#"target: {target}
multitenancy_enabled: true
server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc}
  log_level: warn
usage_stats:
  enabled: false
activity_tracker:
  filepath: ""
memberlist:
  node_name: {target}
  bind_addr: [127.0.0.1]
  bind_port: {memberlist}
  advertise_addr: 127.0.0.1
  advertise_port: {memberlist}
"#,
        http = p.http,
        grpc = p.grpc,
        memberlist = p.memberlist,
    )
}

fn storage(dir: &Path) -> String {
    format!(
        r#"blocks_storage:
  backend: filesystem
  filesystem:
    dir: {bucket}
  tsdb:
    dir: {tsdb}
ingester:
  ring:
    kvstore:
      store: inmemory
    instance_id: test-0
    instance_addr: 127.0.0.1
    min_ready_duration: 0s
    replication_factor: 1
"#,
        bucket = dir.join("bucket").display(),
        tsdb = dir.join("tsdb").display(),
    )
}

async fn get(client: &reqwest::Client, port: u16, path: &str) -> (u16, String) {
    let (code, _, body) = http_get(client, port, path, false).await.unwrap();
    (code, body)
}

async fn get_json(client: &reqwest::Client, port: u16, path: &str) -> (u16, Value) {
    let (code, _, body) = http_get(client, port, path, true).await.unwrap();
    let value = serde_json::from_str(&body).unwrap_or(Value::String(body));
    (code, value)
}


async fn get_tenant_debug(
    client: &reqwest::Client,
    port: u16,
    path: &str,
    tenant: &str,
    proc: &Proc,
) -> (u16, String) {
    let resp = client
        .get(format!("http://127.0.0.1:{port}{path}"))
        .header(LOWER_ORG_ID_HEADER_NAME, tenant)
        .send()
        .await
        .unwrap_or_else(|e| panic!("{} {path}: {e}\n{}", proc.name, proc.log()));
    let code = resp.status().as_u16();
    let body = resp.text().await.unwrap();
    (code, body)
}

async fn get_tenant(
    client: &reqwest::Client,
    port: u16,
    path: &str,
    tenant: &str,
) -> (u16, String) {
    let resp = client
        .get(format!("http://127.0.0.1:{port}{path}"))
        .header(LOWER_ORG_ID_HEADER_NAME, tenant)
        .send()
        .await
        .unwrap();
    let code = resp.status().as_u16();
    let body = resp.text().await.unwrap();
    (code, body)
}

async fn get_json_tenant(
    client: &reqwest::Client,
    port: u16,
    path: &str,
    tenant: &str,
) -> (u16, Value) {
    let (code, body) = get_tenant(client, port, path, tenant).await;
    let value = serde_json::from_str(&body).unwrap_or(Value::String(body));
    (code, value)
}

async fn request(
    client: &reqwest::Client,
    method: reqwest::Method,
    port: u16,
    path: &str,
    tenant: &str,
    body: Option<String>,
    content_type: Option<&str>,
) -> (u16, String) {
    let mut req = client
        .request(method, format!("http://127.0.0.1:{port}{path}"))
        .header(LOWER_ORG_ID_HEADER_NAME, tenant);
    if let Some(content_type) = content_type {
        req = req.header("Content-Type", content_type);
    }
    if let Some(body) = body {
        req = req.body(body);
    }
    let resp = req.send().await.unwrap();
    let code = resp.status().as_u16();
    let body = resp.text().await.unwrap();
    (code, body)
}

async fn boot(which: Impl, name: &str, dir: &Path, yaml: &str) -> (Proc, reqwest::Client) {
    let client = client();
    let proc = start_mimir(which, name, dir, yaml, &[]);
    (proc, client)
}

async fn stop(mut proc: Proc) {
    proc.sigterm();
    let status = proc
        .wait_exit(Duration::from_secs(30))
        .unwrap_or_else(|| panic!("{} did not stop:
{}", proc.name, proc.log()));
    assert!(status.success(), "{} exit {status}:
{}", proc.name, proc.log());
}

fn metric_names(body: &str, prefixes: &[&str]) -> Vec<String> {
    body.lines()
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.split(['{', ' ']).next())
        .filter(|name| prefixes.iter().any(|p| name.starts_with(p)))
        .map(str::to_string)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn normalize_json(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for key in [
                "now",
                "activeAt",
                "keepFiringSince",
                "lastEvaluation",
                "evaluationTime",
                "startsAt",
                "endsAt",
                "updatedAt",
                "fingerprint",
                "versionInfo",
                "uptime",
                "cluster",
            ] {
                map.remove(key);
            }
            for v in map.values_mut() {
                normalize_json(v);
            }
        }
        Value::Array(items) => {
            for v in items {
                normalize_json(v);
            }
        }
        _ => {}
    }
}

fn prometheus_remote_write(series: Vec<cortexpb::TimeSeries>) -> Vec<u8> {
    let req = cortexpb::WriteRequest {
        timeseries: series,
        ..Default::default()
    };
    snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .unwrap()
}

fn push_series(metric: &str, labels: &[(&str, &str)], value: f64, ts: i64) -> cortexpb::TimeSeries {
    let mut all = vec![cortexpb::LabelPair::from_strs("__name__", metric)];
    all.extend(
        labels
            .iter()
            .map(|(n, v)| cortexpb::LabelPair::from_strs(n, v)),
    );
    all.sort_by(|a, b| a.name.cmp(&b.name));
    cortexpb::TimeSeries {
        labels: all,
        samples: vec![cortexpb::Sample {
            value,
            timestamp_ms: ts,
        }],
        ..Default::default()
    }
}

async fn push(
    client: &reqwest::Client,
    port: u16,
    tenant: &str,
    series: Vec<cortexpb::TimeSeries>,
) -> (u16, String) {
    let body = prometheus_remote_write(series);
    let resp = client
        .post(format!("http://127.0.0.1:{port}/api/v1/push"))
        .header(LOWER_ORG_ID_HEADER_NAME, tenant)
        .header("Content-Type", "application/x-protobuf")
        .header("Content-Encoding", "snappy")
        .header("X-Prometheus-Remote-Write-Version", "0.1.0")
        .body(body)
        .send()
        .await
        .unwrap();
    (resp.status().as_u16(), resp.text().await.unwrap())
}

async fn wait_for_value<F, Fut, T>(what: &str, proc: &Proc, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = std::time::Instant::now() + Duration::from_secs(90);
    loop {
        if let Some(value) = probe().await {
            return value;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}\n{}",
            proc.log()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn instant_value(body: &Value) -> Option<f64> {
    body["data"]["result"]
        .as_array()
        .and_then(|r| r.first())
        .and_then(|s| s["value"][1].as_str())
        .and_then(|v| v.parse().ok())
}

fn range_values(body: &Value) -> Vec<f64> {
    body["data"]["result"]
        .as_array()
        .and_then(|r| r.first())
        .and_then(|s| s["values"].as_array())
        .map(|values| {
            values
                .iter()
                .filter_map(|v| v[1].as_str().and_then(|s| s.parse().ok()))
                .collect()
        })
        .unwrap_or_default()
}

fn instant_metric(body: &Value) -> Option<Value> {
    body["data"]["result"]
        .as_array()
        .and_then(|r| r.first())
        .map(|s| s["metric"].clone())
}

fn sorted_strings(body: &Value) -> Vec<String> {
    let mut out: Vec<String> = body["data"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    out.sort();
    out
}

#[test]
fn w4_querier_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            std::fs::create_dir_all(&dir).unwrap();
            let yaml = format!(
                "{}querier:\n  query_store_after: 1h\n  ring:\n    instance_addr: 127.0.0.1\n{}",
                base("querier", &p),
                storage(&dir),
            );
            let (mut proc, client) = boot(which, "querier", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(90)).await;

            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (_, services) = get_json(&client, p.http, "/services").await;
            let names: BTreeSet<String> = services["services"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|s| s["name"].as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            for expected in [
                "querier-lifecycler",
                "distributor-service",
                "ingester-ring",
                "store-queryable",
            ] {
                assert!(
                    names.contains(expected),
                    "{} /services missing {expected}: {names:?}",
                    which.name()
                );
            }
            assert!(
                !names.contains("query-frontend"),
                "{} standalone querier must not run query-frontend",
                which.name()
            );
            assert!(
                !names.contains("query-scheduler"),
                "{} standalone querier must not run query-scheduler",
                which.name()
            );

            // The standalone querier has no push route (only distributor does), so exercise
            // its query engines with deterministic synthetic expressions.
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;
            let now_s = now / 1000;
            let (code, body) = get_tenant(
                &client,
                p.http,
                &format!("/prometheus/api/v1/query?query=vector(42)&time={now_s}"),
                "tenant-q",
            )
            .await;
            assert_eq!(code, 200, "{} instant query: {body}", which.name());
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(instant_value(&parsed), Some(42.0), "{body}");
            assert_eq!(instant_metric(&parsed), Some(serde_json::json!({})), "{body}");

            let (code, body) = get_tenant(
                &client,
                p.http,
                &format!(
                    "/prometheus/api/v1/query_range?query=vector(7)&start={}&end={}&step=1",
                    now_s - 2,
                    now_s + 1
                ),
                "tenant-q",
            )
            .await;
            assert_eq!(code, 200, "{} range query: {body}", which.name());
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(range_values(&parsed).last().copied(), Some(7.0), "{body}");
            assert_eq!(range_values(&parsed).len(), 4, "{body}");

            let parse = |code: u16, body: &str| {
                let value: Value = serde_json::from_str(body).unwrap_or(Value::String(body.into()));
                let mut normalized = value.clone();
                normalize_json(&mut normalized);
                (code, normalized)
            };
            let labels = {
                let (code, body) = get_tenant(
                    &client,
                    p.http,
                    "/prometheus/api/v1/labels",
                    "tenant-q",
                )
                .await;
                parse(code, &body)
            };
            let label_values = {
                let (code, body) = get_tenant(
                    &client,
                    p.http,
                    "/prometheus/api/v1/label/instance/values",
                    "tenant-q",
                )
                .await;
                parse(code, &body)
            };
            let series = {
                let (code, body) = get_tenant(
                    &client,
                    p.http,
                    "/prometheus/api/v1/series?match[]=w4_querier_requests_total",
                    "tenant-q",
                )
                .await;
                parse(code, &body)
            };
            let exemplars = {
                let (code, body) = get_tenant(
                    &client,
                    p.http,
                    "/prometheus/api/v1/query_exemplars?query=up",
                    "tenant-q",
                )
                .await;
                parse(code, &body)
            };

            let (code, body) = get_tenant(
                &client,
                p.http,
                "/prometheus/api/v1/format_query?query=sum(up)",
                "tenant-q",
            )
            .await;
            assert_eq!(code, 200, "{} format query: {body}", which.name());
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(parsed["data"], "sum(up)", "{body}");

            let (code, metrics) = get(&client, p.http, "/metrics").await;
            assert_eq!(code, 200);
            let names = metric_names(&metrics, &["cortex_querier_", "cortex_query_frontend_"]);
            assert!(!names.is_empty(), "{} has no querier metrics", which.name());
            assert!(!names
                .iter()
                .any(|n| n.starts_with("cortex_query_frontend_")));

            procs.push((proc, labels, label_values, series, exemplars, names));
        }
        assert_eq!(procs[0].1, procs[1].1, "labels response differs");
        assert_eq!(procs[0].2, procs[1].2, "label values response differs");
        assert_eq!(procs[0].3, procs[1].3, "series response differs");
        assert_eq!(procs[0].4, procs[1].4, "exemplars response differs");
        assert_eq!(procs[0].5, procs[1].5, "querier metric names differ");
        for (proc, _, _, _, _, _) in procs {
            stop(proc).await;
        }
    });
}


#[test]
fn w4_ruler_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            std::fs::create_dir_all(&dir).unwrap();
            let yaml = format!(
                "{}ruler:\n  evaluation_interval: 1s\n  poll_interval: 1s\n  rule_path: {}\n  enable_api: true\n  ring:\n    instance_addr: 127.0.0.1\n    kvstore:\n      store: inmemory\nruler_storage:\n  backend: filesystem\n  filesystem:\n    dir: {}\n{}",
                base("ruler", &p),
                dir.join("rule-path").display(),
                dir.join("rules").display(),
                storage(&dir),
            );
            std::fs::create_dir_all(dir.join("rules")).unwrap();
            std::fs::create_dir_all(dir.join("rule-path")).unwrap();
            let (mut proc, client) = boot(which, "ruler", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(90)).await;

            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            let (_, services) = get_json(&client, p.http, "/services").await;
            let names: BTreeSet<String> = services["services"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|s| s["name"].as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            for expected in ["ruler", "store-queryable"] {
                assert!(
                    names.contains(expected),
                    "{} /services missing {expected}: {names:?}",
                    which.name()
                );
            }
            assert!(
                !names.contains("ruler-lifecycler"),
                "{} /services should not expose ruler-lifecycler as a module",
                which.name()
            );

            let group = "name: w4_ruler_group\ninterval: 1s\nrules:\n  - record: w4_recorded\n    expr: vector(42)\n  - alert: W4Firing\n    expr: vector(1)\n    for: 0s\n    labels:\n      severity: page\n    annotations:\n      summary: w4 alert\n";
            let (code, body) = request(
                &client,
                reqwest::Method::POST,
                p.http,
                "/prometheus/config/v1/rules/ns-a",
                "tenant-r",
                Some(group.to_string()),
                Some("application/yaml"),
            )
            .await;
            assert_eq!(code, 202, "{} create: {body}", which.name());

            let (code, body) = get_tenant(
                &client,
                p.http,
                "/prometheus/config/v1/rules/ns-a/w4_ruler_group",
                "tenant-r",
            )
            .await;
            assert_eq!(code, 200, "{} get group: {body}", which.name());
            assert!(
                body.contains("w4_recorded"),
                "{} get group body: {body}",
                which.name()
            );
            assert!(
                body.contains("W4Firing"),
                "{} get group body: {body}",
                which.name()
            );

            let (code, body) =
                get_tenant(&client, p.http, "/prometheus/config/v1/rules", "tenant-r").await;
            assert_eq!(code, 200, "{} list: {body}", which.name());
            assert!(body.contains("ns-a"), "{} list body: {body}", which.name());

            let group = wait_for_value("ruler API group", &proc, || {
                let client = &client;
                async move {
                    let (code, rules) =
                        get_json_tenant(client, p.http, "/prometheus/api/v1/rules", "tenant-r")
                            .await;
                    if code != 200 {
                        return None;
                    }
                    rules["data"]["groups"]
                        .as_array()
                        .and_then(|g| g.iter().find(|g| g["name"] == "w4_ruler_group").cloned())
                }
            })
            .await;
            assert_eq!(group["file"], "ns-a");
            assert_eq!(group["rules"].as_array().map(Vec::len), Some(2), "{group}");

            // Wait for the ruler's background evaluation loop to produce the alert.
            let alerts = wait_for_value("ruler alert evaluation", &proc, || {
                let client = &client;
                async move {
                    let (code, body) =
                        get_json_tenant(client, p.http, "/prometheus/api/v1/alerts", "tenant-r")
                            .await;
                    if code != 200 {
                        return None;
                    }
                    let alerts = body["data"]["alerts"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    alerts
                        .iter()
                        .find(|a| a["labels"]["alertname"] == "W4Firing")
                        .cloned()
                }
            })
            .await;
            assert_eq!(alerts["state"], "firing", "{alerts}");
            assert_eq!(alerts["labels"]["severity"], "page", "{alerts}");
            assert_eq!(alerts["annotations"]["summary"], "w4 alert", "{alerts}");

            let (code, body) = request(
                &client,
                reqwest::Method::DELETE,
                p.http,
                "/prometheus/config/v1/rules/ns-a/w4_ruler_group",
                "tenant-r",
                None,
                None,
            )
            .await;
            assert_eq!(code, 202, "{} delete: {body}", which.name());
            let (code, _) = get_tenant(
                &client,
                p.http,
                "/prometheus/config/v1/rules/ns-a/w4_ruler_group",
                "tenant-r",
            )
            .await;
            assert_eq!(code, 404, "{} deleted group should be gone", which.name());

            procs.push((proc, ready, alerts));
        }
        assert_eq!(procs[0].1, procs[1].1, "ready body differs");
        let mut a = procs[0].2.clone();
        let mut b = procs[1].2.clone();
        normalize_json(&mut a);
        normalize_json(&mut b);
        assert_eq!(a, b, "ruler alert API differs");
        for (proc, _, _) in procs {
            stop(proc).await;
        }
    });
}

fn all_yaml(dir: &Path, p: &Ports) -> String {
    format!(
        r#"{base}{storage}ruler:
  rule_path: {rule_path}
  evaluation_interval: 1s
  poll_interval: 1s
  enable_api: true
  ring:
    instance_addr: 127.0.0.1
ruler_storage:
  backend: filesystem
  filesystem:
    dir: {rules_dir}
querier:
  ring:
    instance_addr: 127.0.0.1
frontend:
  address: 127.0.0.1
store_gateway:
  sharding_ring:
    instance_addr: 127.0.0.1
alertmanager:
  data_dir: {am_dir}
  sharding_ring:
    replication_factor: 1
    kvstore:
      store: inmemory
    instance_addr: 127.0.0.1
  enable_api: true
limits:
  ruler_alertmanager_client_config:
    alertmanager_url: http://127.0.0.1:{http}/alertmanager
"#,
        base = base("all,alertmanager", p),
        storage = storage(dir),
        rule_path = dir.join("rule-path").display(),
        rules_dir = dir.join("rules").display(),
        am_dir = dir.join("am").display(),
        http = p.http,
    )
}

fn normalize_alerts(mut value: Value) -> Value {
    normalize_json(&mut value);
    if let Some(alerts) = value.as_array_mut() {
        alerts.sort_by_key(|a| {
            a["labels"]["alertname"]
                .as_str()
                .unwrap_or("")
                .to_string()
        });
        for alert in alerts {
            if let Some(labels) = alert["labels"].as_object_mut() {
                labels.retain(|k, _| {
                    k != "__alert_rule_uid__" && k != "__alert_rule_namespace__"
                });
            }
        }
    }
    value
}

#[test]
fn w4_all_full_stack_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut procs = Vec::new();
        for which in BOTH {
            let p = ports();
            let dir = tmp.path().join(which.name());
            std::fs::create_dir_all(&dir).unwrap();
            let yaml = all_yaml(&dir, &p);
            std::fs::create_dir_all(dir.join("rules")).unwrap();
            std::fs::create_dir_all(dir.join("rule-path")).unwrap();
            let (mut proc, client) = boot(which, "all", &dir, &yaml).await;
            wait_ready(&client, &mut proc, p.http, Duration::from_secs(120)).await;

            let (code, ready) = get(&client, p.http, "/ready").await;
            assert_eq!(code, 200, "{} ready: {ready}", which.name());
            assert_eq!(ready, "ready", "{} ready body", which.name());

            let (_, services) = get_json(&client, p.http, "/services").await;
            let service_list = services["services"].as_array().cloned().unwrap_or_default();
            let names: BTreeSet<String> = service_list
                .iter()
                .filter_map(|s| s["name"].as_str().map(str::to_string))
                .collect();
            for expected in [
                "query-frontend",
                "query-scheduler",
                "querier",
                "ruler",
                "distributor-service",
                "ingester-service",
                "store-gateway",
                "compactor",
            ] {
                assert!(
                    names.contains(expected),
                    "{} /services missing {expected}: {names:?}",
                    which.name()
                );
            }
            for svc in &service_list {
                assert_eq!(
                    svc["status"], "Running",
                    "{} service {} not running: {svc}",
                    which.name(),
                    svc["name"]
                );
            }

            // Push raw samples.
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;
            let series = vec![
                push_series(
                    "w4_all_requests_total",
                    &[("job", "api"), ("instance", "a")],
                    3.0,
                    now,
                ),
                push_series(
                    "w4_all_requests_total",
                    &[("job", "api"), ("instance", "b")],
                    4.0,
                    now,
                ),
            ];
            let (code, body) = push(&client, p.http, "tenant-a", series).await;
            assert_eq!(code, 200, "{} push: {body}", which.name());

            // Instant and range queries through query-frontend -> scheduler -> querier.
            let now_s = now / 1000 + 1;
            let (code, body) = get_tenant_debug(
                &client,
                p.http,
                &format!("/prometheus/api/v1/query?query=sum(w4_all_requests_total)&time={now_s}"),
                "tenant-a",
                &proc,
            )
            .await;
            assert_eq!(code, 200, "{} instant: {body}", which.name());
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(instant_value(&parsed), Some(7.0), "{body}");

            let (code, body) = get_tenant(
                &client,
                p.http,
                &format!(
                    "/prometheus/api/v1/query_range?query=sum(w4_all_requests_total)&start={}&end={}&step=1",
                    now_s - 2,
                    now_s + 2
                ),
                "tenant-a",
            )
            .await;
            assert_eq!(code, 200, "{} range: {body}", which.name());
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(range_values(&parsed).last().copied(), Some(7.0), "{body}");

            let (code, body) =
                get_tenant(&client, p.http, "/prometheus/api/v1/labels", "tenant-a").await;
            assert_eq!(code, 200, "{} labels: {body}", which.name());
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert!(sorted_strings(&parsed).iter().any(|l| l == "job"));

            let (code, body) = get_tenant(
                &client,
                p.http,
                "/prometheus/api/v1/series?match[]=w4_all_requests_total",
                "tenant-a",
            )
            .await;
            assert_eq!(code, 200, "{} series: {body}", which.name());
            let parsed: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(parsed["data"].as_array().map(Vec::len), Some(2), "{body}");

            // Alertmanager tenant config so the Alertmanager starts for this tenant.
            let am_config = "alertmanager_config: |\n  route:\n    receiver: default\n    group_wait: 10ms\n    group_interval: 10ms\n    repeat_interval: 1h\n  receivers:\n    - name: default\n";
            let (code, body) = request(
                &client,
                reqwest::Method::POST,
                p.http,
                "/api/v1/alerts",
                "tenant-a",
                Some(am_config.to_string()),
                Some("application/yaml"),
            )
            .await;
            assert_eq!(code, 201, "{} alertmanager config: {body}", which.name());

            // Upload a recording rule and an alerting rule through the ruler config API.
            let group = "name: w4_all_group\ninterval: 1s\nrules:\n  - record: w4_all:requests:sum\n    expr: sum(w4_all_requests_total)\n  - alert: W4AllFiring\n    expr: sum(w4_all_requests_total) > 0\n    for: 0s\n    labels:\n      severity: page\n    annotations:\n      summary: all stack alert\n";
            let (code, body) = request(
                &client,
                reqwest::Method::POST,
                p.http,
                "/prometheus/config/v1/rules/ns-all",
                "tenant-a",
                Some(group.to_string()),
                Some("application/yaml"),
            )
            .await;
            assert_eq!(code, 202, "{} rule create: {body}", which.name());

            // The recording rule must produce its own series.
            let recorded = wait_for_value("recording rule output", &proc, || {
                let client = &client;
                async move {
                    let now_s = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs();
                    let resp = client
                        .get(format!(
                            "http://127.0.0.1:{}/prometheus/api/v1/query?query=w4_all:requests:sum&time={now_s}",
                            p.http
                        ))
                        .header(LOWER_ORG_ID_HEADER_NAME, "tenant-a")
                        .send()
                        .await
                        .ok()?;
                    if resp.status().as_u16() != 200 {
                        return None;
                    }
                    let body: Value = resp.json().await.ok()?;
                    (instant_value(&body) == Some(7.0)).then_some(body)
                }
            })
            .await;
            assert_eq!(instant_value(&recorded), Some(7.0), "{recorded}");

            // The alerting rule must be visible in the ruler API.
            let (code, rules) =
                get_json_tenant(&client, p.http, "/prometheus/api/v1/rules", "tenant-a").await;
            assert_eq!(code, 200, "{} rules: {rules}", which.name());
            let group = rules["data"]["groups"]
                .as_array()
                .and_then(|g| g.iter().find(|g| g["name"] == "w4_all_group"))
                .unwrap_or_else(|| panic!("{} rules missing group: {rules}", which.name()));
            assert_eq!(group["rules"].as_array().map(Vec::len), Some(2), "{rules}");

            // The firing alert must reach the Alertmanager through the notifier.
            let found = wait_for_value("alert delivery", &proc, || {
                let client = &client;
                async move {
                    let (code, body) = get_json_tenant(
                        client,
                        p.http,
                        "/alertmanager/api/v2/alerts?filter=alertname=W4AllFiring",
                        "tenant-a",
                    )
                    .await;
                    if code != 200 {
                        return None;
                    }
                    let alerts = body.as_array()?.clone();
                    alerts
                        .iter()
                        .find(|a| a["labels"]["alertname"] == "W4AllFiring")
                        .cloned()
                        .map(|alert| Value::Array(vec![alert]))
                }
            })
            .await;
            let alert = found[0].clone();
            assert_eq!(alert["labels"]["severity"], "page", "{found}");
            assert_eq!(
                alert["annotations"]["summary"],
                "all stack alert",
                "{found}"
            );
            assert_eq!(alert["status"]["state"], "active", "{found}");

            let (code, metrics) = get(&client, p.http, "/metrics").await;
            assert_eq!(code, 200);
            let names = metric_names(
                &metrics,
                &[
                    "cortex_ruler_",
                    "cortex_alertmanager_",
                    "cortex_query_scheduler_",
                    "cortex_query_frontend_",
                ],
            );
            assert!(
                names.iter().any(|n| n.starts_with("cortex_ruler_")),
                "{} /metrics missing ruler metrics",
                which.name()
            );
            assert!(
                names
                    .iter()
                    .any(|n| n == "cortex_query_scheduler_connected_frontend_clients"),
                "{} /metrics missing scheduler metrics",
                which.name()
            );
            assert!(
                names
                    .iter()
                    .any(|n| n.starts_with("cortex_query_frontend_")),
                "{} /metrics missing query-frontend metrics",
                which.name()
            );

            procs.push((proc, ready, names, found));
        }
        assert_eq!(procs[0].1, procs[1].1, "ready body differs");
        assert_eq!(procs[0].2, procs[1].2, "metrics names differ");
        assert_eq!(
            normalize_alerts(procs[0].3.clone()),
            normalize_alerts(procs[1].3.clone()),
            "alertmanager alerts differ"
        );
        for (proc, _, _, _) in procs {
            stop(proc).await;
        }
    });
}
