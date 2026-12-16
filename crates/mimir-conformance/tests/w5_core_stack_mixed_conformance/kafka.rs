//! Test 4: Kafka ingest storage with strong read consistency, zone-aware mixed Go + Rust
//! ingesters and hot-reloaded runtime overrides. A Rust distributor writes to a kfake broker
//! (`go-oracle kfake-broker`, franz-go `kfake`), Go and Rust ingesters in zone-a and zone-b own
//! partitions 0 and 1 over memberlist, and a Rust query-frontend + query-scheduler + querier read
//! with `X-Read-Consistency: strong` (tenant-a) or the `ingest_storage_read_consistency: strong`
//! tenant override (tenant-b). Mid-test the runtime config lowers
//! `max_label_names_per_series` for tenant-a. Every response must equal the all-Go stack, every
//! write must be visible to the very next strong read, and each partition must be consumed
//! completely by both its Go and its Rust owner.
//!
//! Upstream: pkg/storage/ingest/writer.go, pkg/storage/ingest/reader.go,
//! pkg/frontend/querymiddleware/read_consistency.go, pkg/api/read_consistency.go,
//! pkg/util/validation/limits.go, pkg/mimir/runtime_config.go.

use std::path::Path;
use std::time::Duration;

use mimir_conformance::oracle::{KfakeBrokerRequest, SpawnedKfakeBroker};
use mimir_conformance::twin::Impl;

use super::common::*;

const TOPIC: &str = "ingest-topic";
const TENANTS: [&str; 2] = ["tenant-a", "tenant-b"];
const FRESH: i64 = 8;
const BULK_SERIES: usize = 24;
const BULK_POINTS: i64 = 20;

const INITIAL_OVERRIDES: &str =
    "overrides:\n  tenant-b:\n    ingest_storage_read_consistency: strong\n";
const LOWERED_OVERRIDES: &str = "overrides:\n  tenant-a:\n    max_label_names_per_series: 3\n  tenant-b:\n    ingest_storage_read_consistency: strong\n";

fn layer(root: &Path, kafka: &str, sched_grpc: u16, fe_grpc: u16) -> String {
    format!(
        r#"ingest_storage:
  enabled: true
  kafka:
    address: {kafka}
    topic: {TOPIC}
    auto_create_topic_enabled: false
    last_produced_offset_poll_interval: 100ms
    wait_strong_read_consistency_timeout: 15s
ingester:
  ring:
    instance_addr: 127.0.0.1
    replication_factor: 1
    zone_awareness_enabled: true
    min_ready_duration: 0s
    final_sleep: 0s
    heartbeat_period: 1s
  partition_ring:
    min_partition_owners_count: 1
    min_partition_owners_duration: 0s
blocks_storage:
  backend: filesystem
  filesystem:
    dir: {bucket}
  bucket_store:
    sync_dir: {sync}
runtime_config:
  file: {runtime}
  period: 1s
frontend:
  address: 127.0.0.1
  port: {fe_grpc}
  scheduler_address: 127.0.0.1:{sched_grpc}
  parallelize_shardable_queries: false
frontend_worker:
  scheduler_address: 127.0.0.1:{sched_grpc}
"#,
        bucket = root.join("bucket").display(),
        sync = root.join("sync").display(),
        runtime = root.join("runtime.yaml").display(),
    )
}

pub struct Stack {
    pub label: String,
    pub root: std::path::PathBuf,
    _kafka: SpawnedKfakeBroker,
    pub ingesters: Vec<(String, Node)>,
    pub distributor: Node,
    pub scheduler: Node,
    pub querier: Node,
    pub frontend: Node,
}

impl Stack {
    pub fn stop(self) {
        self.frontend.stop();
        self.querier.stop();
        self.scheduler.stop();
        self.distributor.stop();
        for (_, n) in self.ingesters {
            n.stop();
        }
    }

    pub fn logs(&self) -> String {
        let mut s = format!(
            "distributor:\n{}\nfrontend:\n{}\nquerier:\n{}\n",
            self.distributor.log_tail(),
            self.frontend.log_tail(),
            self.querier.log_tail()
        );
        for (id, n) in &self.ingesters {
            s.push_str(&format!("{id} ({}):\n{}\n", n.name, n.log_tail()));
        }
        s
    }
}

/// `ingesters` are `(instance id, zone, impl)`; the partition is the instance id suffix.
pub async fn start(
    label: &str,
    root: &Path,
    ingesters: &[(&str, &str, Impl)],
    query: Impl,
) -> Stack {
    let root = root.join(label);
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("runtime.yaml"), INITIAL_OVERRIDES).unwrap();
    let kafka = SpawnedKfakeBroker::spawn(&KfakeBrokerRequest {
        topic: TOPIC.to_string(),
        partitions: 2,
        compression: None,
        records: Vec::new(),
    })
    .expect("spawn kfake broker");
    let addr = kafka.ready.broker_addr.clone();
    let sp = ports();
    let fp = ports();
    let shared = layer(&root, &addr, sp.grpc, fp.grpc);
    let ing_ports: Vec<Ports> = ingesters.iter().map(|_| ports()).collect();
    let seed = ing_ports[0].memberlist;
    let mut nodes = Vec::new();
    for ((id, zone, which), p) in ingesters.iter().zip(&ing_ports) {
        std::fs::create_dir_all(root.join(id)).unwrap();
        let yaml = merged(&[
            &base_layer("ingester", id, p, seed),
            &shared,
            &format!(
                "ingester:\n  ring:\n    instance_id: {id}\n    instance_availability_zone: {zone}\nblocks_storage:\n  tsdb:\n    dir: {}\n",
                root.join(id).join("tsdb").display()
            ),
        ]);
        nodes.push((
            id.to_string(),
            boot(*which, id, &root, &yaml, *p, false).await,
        ));
    }
    let c = client();
    for (_, n) in &mut nodes {
        mimir_conformance::twin::wait_ready(&c, &mut n.proc, n.p.http, Duration::from_secs(120))
            .await;
    }
    for (_, n) in &nodes {
        eventually(
            "partitions 0 and 1 ACTIVE with one owner per zone",
            Duration::from_secs(90),
            || partitions_active(&c, n.p.http),
            || n.log_tail(),
        )
        .await;
    }
    let dp = ports();
    let distributor = boot(
        query,
        "distributor",
        &root,
        &merged(&[
            &base_layer("distributor", "distributor-0", &dp, seed),
            &shared,
        ]),
        dp,
        true,
    )
    .await;
    let scheduler = boot(
        query,
        "query-scheduler",
        &root,
        &merged(&[
            &base_layer("query-scheduler", "scheduler-0", &sp, seed),
            &shared,
        ]),
        sp,
        true,
    )
    .await;
    let qp = ports();
    let querier = boot(
        query,
        "querier",
        &root,
        &merged(&[&base_layer("querier", "querier-0", &qp, seed), &shared]),
        qp,
        true,
    )
    .await;
    let frontend = boot(
        query,
        "query-frontend",
        &root,
        &merged(&[
            &base_layer("query-frontend", "frontend-0", &fp, seed),
            &shared,
        ]),
        fp,
        true,
    )
    .await;
    Stack {
        label: label.to_string(),
        root,
        _kafka: kafka,
        ingesters: nodes,
        distributor,
        scheduler,
        querier,
        frontend,
    }
}

pub struct Observed {
    pub responses: Vec<(String, u16, String)>,
    pub errs: Vec<String>,
    pub per_partition: std::collections::BTreeMap<String, f64>,
}

/// `GET /ingester/partition-ring` (JSON, pkg/ring partition ring status page).
async fn partitions_active(c: &reqwest::Client, port: u16) -> Result<(), String> {
    let resp = c
        .get(format!("http://127.0.0.1:{port}/ingester/partition-ring"))
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let body = resp.text().await.map_err(|e| e.to_string())?;
    let v: serde_json::Value = serde_json::from_str(&body).map_err(|e| format!("{e}: {body}"))?;
    let parts = v["partitions"].as_array().cloned().unwrap_or_default();
    let ready = parts.len() == 2
        && parts.iter().all(|p| {
            let active = match &p["state"] {
                serde_json::Value::Number(n) => n.as_i64() == Some(2),
                serde_json::Value::String(s) => s == "Active" || s == "PartitionActive",
                _ => false,
            };
            active && p["owner_ids"].as_array().map_or(0, Vec::len) == 2
        });
    if ready {
        Ok(())
    } else {
        Err(body)
    }
}

fn strong_headers(tenant: &str) -> Vec<(&'static str, &'static str)> {
    if tenant == "tenant-a" {
        vec![("X-Read-Consistency", "strong")]
    } else {
        Vec::new()
    }
}

async fn wait_writable(c: &reqwest::Client, s: &Stack, t0: i64) {
    eventually(
        "distributor accepting writes to Kafka",
        Duration::from_secs(90),
        || async {
            let (code, body) = push(
                c,
                s.distributor.p.http,
                "tenant-warmup",
                vec![series("w5k_warmup", &[], &[(t0, 1.0)])],
            )
            .await;
            if code == 200 {
                Ok(())
            } else {
                Err(format!("{code} {body}"))
            }
        },
        || s.logs(),
    )
    .await;
}

pub async fn workload(c: &reqwest::Client, s: &Stack, t0: i64) -> Observed {
    let mut responses = Vec::new();
    let mut errs = Vec::new();
    wait_writable(c, s, t0).await;
    let qtime = t0 / 1000 + 120;
    for tenant in TENANTS {
        for i in 0..FRESH {
            let seq = format!("{i}");
            let (code, body) = push(
                c,
                s.distributor.p.http,
                tenant,
                vec![series(
                    "w5k_fresh",
                    &[("seq", &seq)],
                    &[(t0 + i * 1000, i as f64)],
                )],
            )
            .await;
            responses.push((format!("{tenant} push fresh {i}"), code, body));
            let path = format!(
                "/prometheus/api/v1/query?query={}&time={qtime}",
                enc("count(w5k_fresh)")
            );
            let (code, body) =
                get(c, s.frontend.p.http, &path, tenant, &strong_headers(tenant)).await;
            let want = format!("\"{}\"", i + 1);
            if code != 200 || !body.contains(&want) {
                let raw = format!("/prometheus/api/v1/query?query=w5k_fresh&time={qtime}");
                let (rc, rb) =
                    get(c, s.frontend.p.http, &raw, tenant, &strong_headers(tenant)).await;
                tokio::time::sleep(Duration::from_secs(2)).await;
                let (lc, lb) = get(c, s.frontend.p.http, &path, tenant, &[]).await;
                errs.push(format!(
                    "[{}] {tenant}: write {i} not visible to the next strong read: {code} {body}
  raw strong: {rc} {rb}
  count 2s later: {lc} {lb}",
                    s.label
                ));
            }
            responses.push((format!("{tenant} strong read after {i}"), code, body));
        }
        for k in 0..BULK_POINTS {
            let ts = t0 + 30_000 + k * 3_000;
            let batch = (0..BULK_SERIES)
                .map(|i| {
                    let pod = format!("p{i:02}");
                    series(
                        "w5k_bulk_total",
                        &[("pod", &pod), ("job", ["api", "db", "web"][i % 3])],
                        &[(ts, (k * (i as i64 + 1)) as f64)],
                    )
                })
                .collect();
            let (code, body) = push(c, s.distributor.p.http, tenant, batch).await;
            if code != 200 {
                errs.push(format!(
                    "[{}] {tenant} bulk push {k}: {code} {body}",
                    s.label
                ));
            }
        }
        for q in [
            "sum(count_over_time(w5k_bulk_total[5m]))",
            "sum by (job) (w5k_bulk_total)",
            "count_over_time(w5k_bulk_total{pod=\"p07\"}[5m])",
        ] {
            let path = format!("/prometheus/api/v1/query?query={}&time={qtime}", enc(q));
            let (code, body) =
                get(c, s.frontend.p.http, &path, tenant, &strong_headers(tenant)).await;
            responses.push((format!("{tenant} {path}"), code, body));
        }
        let path = format!(
            "/prometheus/api/v1/query_range?query={}&start={}&end={qtime}&step=15",
            enc("sum(w5k_bulk_total)"),
            t0 / 1000
        );
        let (code, body) = get(c, s.frontend.p.http, &path, tenant, &strong_headers(tenant)).await;
        responses.push((format!("{tenant} {path}"), code, body));
    }
    let want_bulk = format!("\"{}\"", BULK_SERIES as i64 * BULK_POINTS);
    for (p, code, body) in &responses {
        if p.contains("sum(count_over_time") && (*code != 200 || !body.contains(&want_bulk)) {
            errs.push(format!(
                "[{}] bulk samples lost: {p}: {code} {body}",
                s.label
            ));
        }
    }

    let labels = [
        ("job", "api"),
        ("pod", "p00"),
        ("instance", "i0"),
        ("region", "r0"),
    ];
    let (code, body) = push(
        c,
        s.distributor.p.http,
        "tenant-a",
        vec![series("w5k_limits", &labels, &[(t0 + 90_000, 1.0)])],
    )
    .await;
    if code != 200 {
        errs.push(format!(
            "[{}] tenant-a 5 labels before reload: {code} {body}",
            s.label
        ));
    }
    responses.push(("tenant-a 5 labels before reload".to_string(), code, body));
    std::fs::write(s.root.join("runtime.yaml"), LOWERED_OVERRIDES).unwrap();
    eventually(
        "runtime config reload on the distributor",
        Duration::from_secs(30),
        || async {
            let (code, body) =
                get(c, s.distributor.p.http, "/runtime_config", "tenant-a", &[]).await;
            if code == 200 && body.contains("max_label_names_per_series: 3\n") {
                Ok(())
            } else {
                Err(format!("{code} {body}"))
            }
        },
        || s.logs(),
    )
    .await;
    let discarded = |m: &str| {
        metric_sum(
            m,
            "cortex_discarded_samples_total",
            &[
                ("reason", "max_label_names_per_series"),
                ("user", "tenant-a"),
            ],
        )
    };
    let d0 = discarded(&s.distributor.metrics(c).await);
    let (code, body) = push(
        c,
        s.distributor.p.http,
        "tenant-a",
        vec![series("w5k_limits", &labels, &[(t0 + 91_000, 2.0)])],
    )
    .await;
    let d1 = discarded(&s.distributor.metrics(c).await);
    if d0 != 0.0 || d1 != 1.0 {
        errs.push(format!(
            "[{}] hot-reloaded max_label_names_per_series=3 must discard the 5-label sample: discarded {d0} -> {d1}, push {code} {body}",
            s.label
        ));
    }
    responses.push((
        format!("tenant-a 5 labels after reload (discarded {d0} -> {d1})"),
        code,
        body,
    ));
    let (code, body) = push(
        c,
        s.distributor.p.http,
        "tenant-b",
        vec![series("w5k_limits", &labels, &[(t0 + 91_000, 2.0)])],
    )
    .await;
    if code != 200 {
        errs.push(format!(
            "[{}] tenant-b 5 labels after reload: {code} {body}",
            s.label
        ));
    }
    responses.push(("tenant-b 5 labels after reload".to_string(), code, body));
    let path = format!(
        "/prometheus/api/v1/query?query={}&time={qtime}",
        enc("w5k_limits")
    );
    for tenant in TENANTS {
        let (code, body) = get(c, s.frontend.p.http, &path, tenant, &strong_headers(tenant)).await;
        responses.push((format!("{tenant} {path}"), code, body));
    }

    let ingested = |m: &str| metric_sum(m, "cortex_ingester_ingested_samples_total", &[]);
    let mut by_zone = std::collections::BTreeMap::<String, f64>::new();
    let mut by_partition = std::collections::BTreeMap::<String, Vec<(String, f64)>>::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        by_zone.clear();
        by_partition.clear();
        for (id, n) in &s.ingesters {
            let v = ingested(&n.metrics(c).await);
            let zone = id
                .rsplit_once('-')
                .map(|x| x.0)
                .unwrap_or_default()
                .to_string();
            let part = id.rsplit('-').next().unwrap_or_default().to_string();
            *by_zone.entry(zone).or_default() += v;
            by_partition
                .entry(part)
                .or_default()
                .push((n.name.clone(), v));
        }
        let zones: Vec<f64> = by_zone.values().copied().collect();
        let complete = zones.len() == 2
            && zones[0] == zones[1]
            && by_partition
                .values()
                .all(|o| o.iter().all(|(_, v)| *v == o[0].1));
        if complete || std::time::Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let min_expected = (2 * (FRESH + BULK_SERIES as i64 * BULK_POINTS)) as f64;
    let zones: Vec<f64> = by_zone.values().copied().collect();
    if zones.len() != 2 || zones[0] != zones[1] || zones[0] < min_expected {
        errs.push(format!(
            "[{}] zones did not each consume every partition (>= {min_expected} samples): {by_partition:?}",
            s.label
        ));
    }
    for (part, owners) in &by_partition {
        if owners.iter().any(|(_, v)| *v != owners[0].1 || *v == 0.0) {
            errs.push(format!(
                "[{}] partition {part} owners consumed different sample counts: {owners:?}",
                s.label
            ));
        }
    }
    let mut per_partition: std::collections::BTreeMap<String, f64> = by_partition
        .iter()
        .map(|(p, owners)| (p.clone(), owners.first().map_or(0.0, |o| o.1)))
        .collect();
    per_partition.insert(
        "total".to_string(),
        zones.first().copied().unwrap_or_default(),
    );
    Observed {
        responses,
        errs,
        per_partition,
    }
}

pub fn run() {
    let _permit = heavy_permit();
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let c = client();
        let t0 = (now_ms() - 10 * 60_000) / 1000 * 1000;
        let go = start(
            "all-go",
            tmp.path(),
            &[
                ("ingester-zone-a-0", "zone-a", Impl::Go),
                ("ingester-zone-a-1", "zone-a", Impl::Go),
                ("ingester-zone-b-0", "zone-b", Impl::Go),
                ("ingester-zone-b-1", "zone-b", Impl::Go),
            ],
            Impl::Go,
        )
        .await;
        let go_obs = workload(&c, &go, t0).await;
        let mut errs = go_obs.errs.clone();
        if !errs.is_empty() {
            errs.push(format!("all-Go logs:\n{}", go.logs()));
        }
        go.stop();
        let mixed = start(
            "mixed",
            tmp.path(),
            &[
                ("ingester-zone-a-0", "zone-a", Impl::Go),
                ("ingester-zone-a-1", "zone-a", Impl::Rust),
                ("ingester-zone-b-0", "zone-b", Impl::Rust),
                ("ingester-zone-b-1", "zone-b", Impl::Go),
            ],
            Impl::Rust,
        )
        .await;
        let obs = workload(&c, &mixed, t0).await;
        errs.extend(obs.errs.clone());
        if go_obs.per_partition != obs.per_partition {
            errs.push(format!(
                "samples per partition differ (series -> partition routing): all-go {:?} mixed {:?}",
                go_obs.per_partition, obs.per_partition
            ));
        }
        for ((p, gc, gb), (_, rc, rb)) in go_obs.responses.iter().zip(&obs.responses) {
            if gc != rc || gb != rb {
                errs.push(format!("{p}\n  all-go: {gc} {gb}\n  mixed:  {rc} {rb}"));
            }
        }
        if !errs.is_empty() {
            errs.push(format!("mixed logs:\n{}", mixed.logs()));
        }
        mixed.stop();
        assert!(
            errs.is_empty(),
            "{} mismatches:\n{}",
            errs.len(),
            errs.join("\n")
        );
    });
}
