use std::path::Path;
use std::time::{Duration, Instant};

use mimir_common::block_on_for_tests;
use mimir_conformance::twin::{http_get, Impl, Proc};
use mimir_proto::cortexpb;
use mimir_proto::prost::Message as _;
use serde_json::Value;

use super::shared::{
    boot, client, http_get_json, now_ms, percent_encode, poll_until, ports, stop, Ports,
};

const TENANT_A: &str = "tenant-a";
const TENANT_B: &str = "tenant-b";

fn ingester_yaml(p: &Ports, dir: &Path, name: &str) -> String {
    format!(
        r#"target: ingester
multitenancy_enabled: true
usage_stats:
  enabled: false

server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc}
  log_level: warn

memberlist:
  node_name: {name}
  bind_addr: ["127.0.0.1"]
  bind_port: {ml}
  advertise_addr: 127.0.0.1
  advertise_port: {ml}

ingest_storage:
  enabled: false

ingester:
  push_grpc_method_enabled: true
  ring:
    instance_id: {name}
    instance_addr: 127.0.0.1
    instance_port: {grpc}
    num_tokens: 128
    replication_factor: 1
    heartbeat_period: 500ms
    heartbeat_timeout: 5s
    min_ready_duration: 0s
    final_sleep: 0s
    kvstore:
      store: memberlist

blocks_storage:
  backend: filesystem
  filesystem:
    dir: {bucket}
  tsdb:
    dir: {tsdb}
    ship_interval: 0s

limits:
  name_validation_scheme: utf8
  max_global_exemplars_per_user: 1000
  max_global_series_per_user: 100000
  max_global_metadata_per_user: 10000
  query_ingesters_within: 13h
  out_of_order_time_window: 1h
  past_grace_period: 1h
"#,
        http = p.http,
        grpc = p.grpc,
        ml = p.memberlist,
        bucket = dir.join("bucket").display(),
        tsdb = dir.join("tsdb").display(),
    )
}

fn distributor_yaml(p: &Ports, ml_seed: u16, name: &str) -> String {
    format!(
        r#"target: distributor
multitenancy_enabled: true
usage_stats:
  enabled: false

server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc}
  log_level: warn

memberlist:
  node_name: {name}
  bind_addr: ["127.0.0.1"]
  bind_port: {ml}
  advertise_addr: 127.0.0.1
  advertise_port: {ml}
  join_members: ["127.0.0.1:{ml_seed}"]

ingest_storage:
  enabled: false

ingester_client:
  grpc_client_config:
    grpc_compression: s2

ingester:
  ring:
    replication_factor: 1
    kvstore:
      store: memberlist

distributor:
  influx_endpoint_enabled: true
  ring:
    instance_id: {name}
    instance_addr: 127.0.0.1
    instance_port: {grpc}
    kvstore:
      store: memberlist

limits:
  name_validation_scheme: utf8
  max_global_exemplars_per_user: 1000
  max_global_series_per_user: 100000
  max_global_metadata_per_user: 10000
  query_ingesters_within: 13h
  out_of_order_time_window: 1h
  past_grace_period: 1h
"#,
        http = p.http,
        grpc = p.grpc,
        ml = p.memberlist,
    )
}

fn querier_yaml(p: &Ports, ml_seed: u16, dir: &Path, name: &str) -> String {
    format!(
        r#"target: querier
multitenancy_enabled: true
usage_stats:
  enabled: false

server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc}
  log_level: warn

memberlist:
  node_name: {name}
  bind_addr: ["127.0.0.1"]
  bind_port: {ml}
  advertise_addr: 127.0.0.1
  advertise_port: {ml}
  join_members: ["127.0.0.1:{ml_seed}"]

ingester:
  ring:
    replication_factor: 1
    kvstore:
      store: memberlist

querier:
  query_store_after: 12h
  ring:
    instance_id: {name}
    instance_addr: 127.0.0.1
    instance_port: {grpc}
    kvstore:
      store: memberlist

blocks_storage:
  backend: filesystem
  filesystem:
    dir: {bucket}

limits:
  name_validation_scheme: utf8
  query_ingesters_within: 13h
"#,
        http = p.http,
        grpc = p.grpc,
        ml = p.memberlist,
        bucket = dir.join("bucket").display(),
    )
}

struct Side {
    which: Impl,
    ingester: Proc,
    distributor: Proc,
    querier: Proc,
    dist_http: u16,
    querier_http: u16,
}

async fn start_side(which: Impl, dir: &Path) -> Side {
    let ing = ports();
    let dist = ports();
    let querier = ports();
    std::fs::create_dir_all(dir.join("bucket")).unwrap();
    std::fs::create_dir_all(dir.join("tsdb")).unwrap();

    let (ingester, _) = boot(
        which,
        &format!("ingester-{}", which.name()),
        &dir.join("ing"),
        &ingester_yaml(&ing, dir, &format!("ingester-{}", which.name())),
        ing.http,
        Duration::from_secs(60),
    )
    .await;
    let (distributor, dist_client) = boot(
        which,
        &format!("dist-{}", which.name()),
        &dir.join("dist"),
        &distributor_yaml(&dist, ing.memberlist, &format!("dist-{}", which.name())),
        dist.http,
        Duration::from_secs(60),
    )
    .await;
    let (querier_proc, q_client) = boot(
        Impl::Go,
        &format!("querier-{}", which.name()),
        &dir.join("querier"),
        &querier_yaml(
            &querier,
            ing.memberlist,
            dir,
            &format!("querier-{}", which.name()),
        ),
        querier.http,
        Duration::from_secs(60),
    )
    .await;

    let dist_ok = poll_until(Duration::from_secs(30), || async {
        http_get(&dist_client, dist.http, "/ingester/ring", true)
            .await
            .is_ok_and(|(code, _, body)| code == 200 && body.contains("ACTIVE"))
    })
    .await;
    assert!(
        dist_ok,
        "{} distributor ring did not converge",
        which.name()
    );
    let querier_ok = poll_until(Duration::from_secs(30), || async {
        http_get(&q_client, querier.http, "/ingester/ring", true)
            .await
            .is_ok_and(|(code, _, body)| code == 200 && body.contains("ACTIVE"))
    })
    .await;
    assert!(querier_ok, "{} querier ring did not converge", which.name());

    Side {
        which,
        ingester,
        distributor,
        querier: querier_proc,
        dist_http: dist.http,
        querier_http: querier.http,
    }
}

fn labels(pairs: &[(&str, &str)]) -> Vec<cortexpb::LabelPair> {
    pairs
        .iter()
        .map(|(name, value)| cortexpb::LabelPair::from_strs(*name, *value))
        .collect()
}

fn ts(labels_pairs: &[(&str, &str)], value: f64, timestamp_ms: i64) -> cortexpb::TimeSeries {
    cortexpb::TimeSeries {
        labels: labels(labels_pairs),
        samples: vec![cortexpb::Sample {
            value,
            timestamp_ms,
        }],
        ..Default::default()
    }
}

fn snappy(bytes: &[u8]) -> Vec<u8> {
    snap::raw::Encoder::new().compress_vec(bytes).unwrap()
}

async fn query_value(client: &reqwest::Client, port: u16, tenant: &str, expr: &str) -> Option<f64> {
    let now_s = now_ms() / 1000;
    let path = format!(
        "/prometheus/api/v1/query?query={}&time={}",
        percent_encode(expr),
        now_s
    );
    let (code, body) = http_get_json(client, port, &path, Some(tenant)).await;
    assert_eq!(code, 200, "{tenant} query {expr}: {body}");
    let value: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(value["status"], "success", "{expr}: {body}");
    value["data"]["result"]
        .as_array()
        .and_then(|results| results.first())
        .and_then(|series| series["value"][1].as_str())
        .and_then(|raw| raw.parse::<f64>().ok())
}

async fn wait_query_value(
    client: &reqwest::Client,
    port: u16,
    tenant: &str,
    expr: &str,
) -> Option<f64> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(value) = query_value(client, port, tenant, expr).await {
            return Some(value);
        }
        assert!(
            Instant::now() < deadline,
            "query {expr} never returned data"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn push_rw1(
    client: &reqwest::Client,
    side: &Side,
    tenant: &str,
    req: &cortexpb::WriteRequest,
) -> (u16, String) {
    let compressed = snappy(&req.encode_to_vec());
    let (code, _, body) = super::shared::http_post_bytes(
        client,
        side.dist_http,
        "/api/v1/push",
        tenant,
        compressed,
        &[
            ("Content-Type", "application/x-protobuf"),
            ("Content-Encoding", "snappy"),
            ("X-Prometheus-Remote-Write-Version", "0.1.0"),
        ],
    )
    .await;
    (code, body)
}

async fn push_rw2(
    client: &reqwest::Client,
    side: &Side,
    tenant: &str,
    req: &cortexpb::WriteRequestRw2,
) -> (u16, reqwest::header::HeaderMap, String) {
    let compressed = snappy(&req.encode_to_vec());
    super::shared::http_post_bytes(
        client,
        side.dist_http,
        "/api/v1/push",
        tenant,
        compressed,
        &[
            (
                "Content-Type",
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            ),
            ("Content-Encoding", "snappy"),
            ("X-Prometheus-Remote-Write-Version", "2.0.0"),
        ],
    )
    .await
}

fn rw2_request(
    metric: &str,
    job: &str,
    value: f64,
    timestamp_ms: i64,
) -> cortexpb::WriteRequestRw2 {
    cortexpb::WriteRequestRw2 {
        symbols: vec![
            "".to_string(),
            "__name__".to_string(),
            metric.to_string(),
            "job".to_string(),
            job.to_string(),
        ],
        timeseries: vec![cortexpb::TimeSeriesRw2 {
            labels_refs: vec![1, 2, 3, 4],
            samples: vec![cortexpb::Sample {
                value,
                timestamp_ms,
            }],
            ..Default::default()
        }],
    }
}

fn otlp_payload(metric: &str, value: f64, time_ms: i64) -> Value {
    serde_json::json!({
        "resourceMetrics": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "hardcore"}}
            ]},
            "scopeMetrics": [{
                "scope": {"name": "hardcore"},
                "metrics": [{
                    "name": metric,
                    "gauge": {"dataPoints": [{
                        "timeUnixNano": (time_ms * 1_000_000).to_string(),
                        "asDouble": value,
                        "attributes": [{"key": "protocol", "value": {"stringValue": "otlp"}}]
                    }]}
                }]
            }]
        }]
    })
}

async fn check_side(client: &reqwest::Client, side: &Side) {
    let label = side.which.name();
    let now = now_ms();
    let sample_time = now - 60_000;

    let rw1 = cortexpb::WriteRequest {
        timeseries: vec![ts(
            &[("__name__", "hardcore_rw1"), ("job", "twin")],
            11.5,
            sample_time,
        )],
        ..Default::default()
    };
    let (code, body) = push_rw1(client, side, TENANT_A, &rw1).await;
    assert_eq!(code, 200, "{label} RW1 push: {body}");
    assert_eq!(
        wait_query_value(client, side.querier_http, TENANT_A, "hardcore_rw1").await,
        Some(11.5),
        "{label} RW1 query"
    );

    let rw2 = rw2_request("hardcore_rw2", "twin", 22.5, sample_time);
    let (code, headers, body) = push_rw2(client, side, TENANT_A, &rw2).await;
    assert_eq!(code, 200, "{label} RW2 push: {body}");
    assert_eq!(
        headers
            .get("X-Prometheus-Remote-Write-Samples-Written")
            .and_then(|v| v.to_str().ok()),
        Some("1"),
        "{label} RW2 samples-written header"
    );
    assert_eq!(
        wait_query_value(client, side.querier_http, TENANT_A, "hardcore_rw2").await,
        Some(22.5),
        "{label} RW2 query"
    );

    let otlp = otlp_payload("hardcore_otlp", 33.5, sample_time);
    let (code, _, body) = super::shared::http_post_bytes(
        client,
        side.dist_http,
        "/otlp/v1/metrics",
        TENANT_A,
        serde_json::to_vec(&otlp).unwrap(),
        &[("Content-Type", "application/json")],
    )
    .await;
    assert_eq!(code, 200, "{label} OTLP push: {body}");
    assert_eq!(
        wait_query_value(
            client,
            side.querier_http,
            TENANT_A,
            r#"hardcore_otlp{protocol="otlp"}"#
        )
        .await,
        Some(33.5),
        "{label} OTLP query"
    );

    let influx = format!("hardcore_influx,protocol=influx value=44.5 {sample_time}");
    let (code, _, body) = super::shared::http_post_bytes(
        client,
        side.dist_http,
        "/api/v1/push/influx/write?precision=ms",
        TENANT_A,
        influx.into_bytes(),
        &[("Content-Type", "text/plain")],
    )
    .await;
    assert_eq!(code, 204, "{label} Influx push: {body}");
    assert_eq!(
        wait_query_value(
            client,
            side.querier_http,
            TENANT_A,
            r#"hardcore_influx{protocol="influx"}"#
        )
        .await,
        Some(44.5),
        "{label} Influx query"
    );

    let mixed = cortexpb::WriteRequest {
        timeseries: vec![
            ts(
                &[("__name__", "hardcore_partial_ok"), ("job", "twin")],
                55.5,
                sample_time,
            ),
            ts(
                &[("__name__", "hardcore_partial_bad"), ("job", "twin")],
                66.5,
                now + 3_600_000,
            ),
        ],
        ..Default::default()
    };
    let (code, body) = push_rw1(client, side, TENANT_A, &mixed).await;
    assert_eq!(code, 400, "{label} partial push status: {body}");
    assert!(
        body.contains("too far in the future"),
        "{label} partial error: {body}"
    );
    assert_eq!(
        wait_query_value(client, side.querier_http, TENANT_A, "hardcore_partial_ok").await,
        Some(55.5),
        "{label} partial survivors query"
    );
    assert_eq!(
        query_value(client, side.querier_http, TENANT_A, "hardcore_partial_bad").await,
        None,
        "{label} rejected sample must not be ingested"
    );

    let tenant_b = cortexpb::WriteRequest {
        timeseries: vec![ts(
            &[("__name__", "hardcore_tenant"), ("job", "twin")],
            77.5,
            sample_time,
        )],
        ..Default::default()
    };
    let (code, body) = push_rw1(client, side, TENANT_A, &tenant_b).await;
    assert_eq!(code, 200, "{label} tenant-a isolation push: {body}");
    let (code, body) = push_rw1(client, side, TENANT_B, &tenant_b).await;
    assert_eq!(code, 200, "{label} tenant-b isolation push: {body}");
    assert_eq!(
        wait_query_value(client, side.querier_http, TENANT_B, "hardcore_tenant").await,
        Some(77.5),
        "{label} tenant-b query"
    );
    assert_eq!(
        query_value(client, side.querier_http, TENANT_A, "hardcore_tenant").await,
        Some(77.5),
        "{label} tenant-a query"
    );
    assert_eq!(
        query_value(client, side.querier_http, "tenant-c", "hardcore_tenant").await,
        None,
        "{label} tenant-c must not see other tenants"
    );
}

#[test]
fn suite3_distributor_ingestion_twin() {
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let client = client();
        for which in [Impl::Go, Impl::Rust] {
            let dir = tmp.path().join(which.name());
            std::fs::create_dir_all(&dir).unwrap();
            let side = start_side(which, &dir).await;
            check_side(&client, &side).await;
            stop(side.querier).await;
            stop(side.distributor).await;
            stop(side.ingester).await;
        }
    });
}
