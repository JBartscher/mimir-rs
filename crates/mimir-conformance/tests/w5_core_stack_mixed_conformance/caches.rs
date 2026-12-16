//! Test 2: all four memcached caches live. The query-frontend results cache
//! (`frontend.results_cache`, cache name `frontend-cache`) and the store-gateway chunks, index and
//! metadata caches (`blocks_storage.bucket_store.{chunks,index,metadata}_cache`, cache names
//! `chunks-cache`, `index-cache`, `metadata-cache`) point at a real memcached with config identical
//! to Go. A warm pass must populate all four (dskit `thanos_cache_operations_total{operation="set"}`,
//! memcached item counts), a repeat pass must hit all four (`thanos_cache_hits_total`; the
//! metadata cache is only read by store-gateway bucket syncs, so its hits are awaited across one
//! `sync_interval`), and every response must equal the all-Go stack.
//!
//! Upstream: pkg/storage/tsdb/caching_config.go, pkg/storage/tsdb/indexcache/remote.go,
//! pkg/frontend/querymiddleware/results_cache.go, vendor/github.com/grafana/dskit/cache.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use mimir_conformance::free_test_port;
use mimir_conformance::twin::Impl;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::blocks::{write_block, write_bucket_index, SeriesSpec};
use super::common::*;

const TENANT: &str = "tenant-a";
const H2: i64 = 2 * 3_600_000;
pub const CACHES: [&str; 4] = [
    "frontend-cache",
    "chunks-cache",
    "index-cache",
    "metadata-cache",
];

pub struct Memcached {
    id: String,
    pub port: u16,
}

impl Memcached {
    pub async fn start() -> Self {
        let port = free_test_port();
        let out = std::process::Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "--label",
                "org.mimir-rs.conformance=w5-core-stack",
                "-p",
                &format!("127.0.0.1:{port}:11211"),
                "memcached:1.6",
                "-m",
                "256",
                "-I",
                "4m",
            ])
            .output()
            .expect("docker run memcached");
        assert!(out.status.success(), "docker run memcached: {out:?}");
        let mc = Self {
            id: String::from_utf8_lossy(&out.stdout).trim().to_string(),
            port,
        };
        eventually(
            "memcached version",
            Duration::from_secs(60),
            || mc.command("version\r\n", "\r\n"),
            String::new,
        )
        .await;
        mc
    }

    pub fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    async fn command(&self, cmd: &str, terminator: &str) -> Result<String, String> {
        let mut s = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .map_err(|e| e.to_string())?;
        s.write_all(cmd.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        let mut buf = Vec::new();
        let mut chunk = [0u8; 65536];
        loop {
            let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut chunk))
                .await
                .map_err(|_| "memcached read timeout".to_string())?
                .map_err(|e| e.to_string())?;
            if n == 0 {
                return Err(format!(
                    "memcached closed: {}",
                    String::from_utf8_lossy(&buf)
                ));
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.ends_with(terminator.as_bytes()) {
                return Ok(String::from_utf8_lossy(&buf).into_owned());
            }
        }
    }

    pub async fn stats(&self) -> BTreeMap<String, u64> {
        let out = self.command("stats\r\n", "END\r\n").await.unwrap();
        out.lines()
            .filter_map(|l| {
                let mut it = l.strip_prefix("STAT ")?.split(' ');
                Some((it.next()?.to_string(), it.next()?.trim().parse().ok()?))
            })
            .collect()
    }

    pub async fn keys(&self) -> BTreeSet<String> {
        let out = self
            .command("lru_crawler metadump all\r\n", "END\r\n")
            .await
            .unwrap();
        out.lines()
            .filter_map(|l| l.strip_prefix("key="))
            .map(|l| percent_decode(l.split(' ').next().unwrap_or_default()))
            .collect()
    }

    pub async fn flush(&self) {
        let out = self.command("flush_all\r\n", "\r\n").await.unwrap();
        assert_eq!(out.trim(), "OK");
    }
}

impl Drop for Memcached {
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", &self.id])
            .output();
    }
}

fn storage_layer(bucket: &Path, sync: &Path, mc: &str) -> String {
    format!(
        r#"blocks_storage:
  backend: filesystem
  filesystem:
    dir: {bucket}
  bucket_store:
    sync_dir: {sync}
    sync_interval: 5s
    index_cache:
      backend: memcached
      memcached:
        addresses: {mc}
    chunks_cache:
      backend: memcached
      memcached:
        addresses: {mc}
    metadata_cache:
      backend: memcached
      memcached:
        addresses: {mc}
ingester:
  ring:
    replication_factor: 1
"#,
        bucket = bucket.display(),
        sync = sync.display(),
    )
}

fn frontend_layer(sched_grpc: u16, fe_grpc: u16, mc: &str) -> String {
    format!(
        r#"frontend:
  address: 127.0.0.1
  port: {fe_grpc}
  scheduler_address: 127.0.0.1:{sched_grpc}
  cache_results: true
  results_cache:
    backend: memcached
    memcached:
      addresses: {mc}
frontend_worker:
  scheduler_address: 127.0.0.1:{sched_grpc}
"#
    )
}

pub fn seed(bucket: &Path, base: i64) -> Vec<mimir_storage::BlockMeta> {
    let mut metas = Vec::new();
    for b in 0..2i64 {
        let mint = base + b * H2;
        let series: Vec<SeriesSpec> = (0..40)
            .map(|i| {
                let labels = vec![
                    ("__name__".to_string(), "w5_cache_total".to_string()),
                    (
                        "job".to_string(),
                        ["api", "db", "web", "lb"][i % 4].to_string(),
                    ),
                    ("pod".to_string(), format!("p{i:02}")),
                ];
                let samples = (0..240)
                    .map(|k| (mint + k * 30_000, ((b * 240 + k) * (i as i64 + 1)) as f64))
                    .collect();
                (labels, samples)
            })
            .collect();
        metas.push(write_block(bucket, TENANT, mint, mint + H2, &series));
    }
    metas
}

pub fn read_paths(base: i64) -> Vec<String> {
    let s = base / 1000;
    let mut out = Vec::new();
    for q in [
        "sum by (job) (rate(w5_cache_total[5m]))",
        "max by (pod) (w5_cache_total)",
        "count(w5_cache_total)",
    ] {
        out.push(format!(
            "/prometheus/api/v1/query_range?query={}&start={}&end={}&step=60",
            enc(q),
            s + 600,
            s + 4 * 3600 - 600
        ));
    }
    out.push(format!(
        "/prometheus/api/v1/query?query={}&time={}",
        enc("topk(5, w5_cache_total)"),
        s + 3600
    ));
    out.push(format!(
        "/prometheus/api/v1/series?match[]={}&start={}&end={}",
        enc("w5_cache_total{job=\"db\"}"),
        s,
        s + 4 * 3600
    ));
    out.push(format!(
        "/prometheus/api/v1/label/pod/values?start={}&end={}",
        s,
        s + 4 * 3600
    ));
    out
}

pub struct Stack {
    pub gateway: Node,
    pub scheduler: Node,
    pub querier: Node,
    pub frontend: Node,
    pub mc: Memcached,
}

impl Stack {
    pub fn stop(self) {
        self.frontend.stop();
        self.querier.stop();
        self.scheduler.stop();
        self.gateway.stop();
    }

    pub fn logs(&self) -> String {
        format!(
            "frontend:\n{}\nquerier:\n{}\nstore-gateway:\n{}",
            self.frontend.log_tail(),
            self.querier.log_tail(),
            self.gateway.log_tail()
        )
    }
}

pub async fn start_stack(which: Impl, root: &Path, bucket: &Path) -> Stack {
    let mc = Memcached::start().await;
    let root = root.join(which.name());
    let gp = ports();
    let seed_ml = gp.memberlist;
    let st = |name: &str| storage_layer(bucket, &root.join(format!("sync-{name}")), &mc.address());
    let gateway = boot(
        which,
        "store-gateway",
        &root,
        &merged(&[
            &base_layer("store-gateway", "store-gateway-0", &gp, seed_ml),
            &st("sg"),
        ]),
        gp,
        true,
    )
    .await;
    let sp = ports();
    let fp = ports();
    let qp = ports();
    let fl = frontend_layer(sp.grpc, fp.grpc, &mc.address());
    let scheduler = boot(
        which,
        "query-scheduler",
        &root,
        &merged(&[
            &base_layer("query-scheduler", "scheduler-0", &sp, seed_ml),
            &st("sched"),
            &fl,
        ]),
        sp,
        true,
    )
    .await;
    let querier = boot(
        which,
        "querier",
        &root,
        &merged(&[
            &base_layer("querier", "querier-0", &qp, seed_ml),
            &st("querier"),
            &fl,
        ]),
        qp,
        true,
    )
    .await;
    let frontend = boot(
        which,
        "query-frontend",
        &root,
        &merged(&[
            &base_layer("query-frontend", "frontend-0", &fp, seed_ml),
            &st("fe"),
            &fl,
        ]),
        fp,
        true,
    )
    .await;
    Stack {
        gateway,
        scheduler,
        querier,
        frontend,
        mc,
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CacheCounters {
    pub requests: f64,
    pub hits: f64,
    pub sets: f64,
}

pub async fn counters(
    client: &reqwest::Client,
    stack: &Stack,
) -> BTreeMap<&'static str, CacheCounters> {
    let fe = stack.frontend.metrics(client).await;
    let sg = stack.gateway.metrics(client).await;
    let mut out = BTreeMap::new();
    for name in CACHES {
        let m = if name == "frontend-cache" { &fe } else { &sg };
        out.insert(
            name,
            CacheCounters {
                requests: metric_sum(m, "thanos_cache_requests_total", &[("name", name)]),
                hits: metric_sum(m, "thanos_cache_hits_total", &[("name", name)]),
                sets: metric_sum(
                    m,
                    "thanos_cache_operations_total",
                    &[("name", name), ("operation", "set")],
                ) + metric_sum(
                    m,
                    "thanos_cache_operations_total",
                    &[("name", name), ("operation", "add")],
                ),
            },
        );
    }
    out
}

pub async fn reads(
    client: &reqwest::Client,
    stack: &Stack,
    base: i64,
) -> Vec<(String, u16, String)> {
    let mut out = Vec::new();
    for p in read_paths(base) {
        let (code, body) = get(client, stack.frontend.p.http, &p, TENANT, &[]).await;
        out.push((p, code, body));
    }
    out
}

pub struct Observed {
    pub direct: Vec<(String, u16, String)>,
    pub warm: Vec<(String, u16, String)>,
    pub repeat: Vec<(String, u16, String)>,
    pub c0: BTreeMap<&'static str, CacheCounters>,
    pub c1: BTreeMap<&'static str, CacheCounters>,
    pub c2: BTreeMap<&'static str, CacheCounters>,
    pub items_after_warm: u64,
    pub keys: BTreeSet<String>,
}

pub async fn observe(client: &reqwest::Client, stack: &Stack, base: i64) -> Observed {
    let probe = format!(
        "/prometheus/api/v1/query?query={}&time={}",
        enc("count(w5_cache_total)"),
        base / 1000 + 3600
    );
    eventually(
        "store-gateway serving the seeded blocks",
        Duration::from_secs(120),
        || {
            let probe = probe.clone();
            async move {
                let (code, body) = get(client, stack.frontend.p.http, &probe, TENANT, &[]).await;
                if code == 200 && body.contains("\"40\"") {
                    Ok(())
                } else {
                    Err(format!("{code} {body}"))
                }
            }
        },
        || stack.logs(),
    )
    .await;
    stack.mc.flush().await;
    let c0 = counters(client, stack).await;
    let warm = reads(client, stack, base).await;
    let c1 = counters(client, stack).await;
    let items_after_warm = stack
        .mc
        .stats()
        .await
        .get("curr_items")
        .copied()
        .unwrap_or(0);
    let repeat = reads(client, stack, base).await;
    let mut direct = Vec::new();
    for p in read_paths(base) {
        let (code, body) = get(client, stack.querier.p.http, &p, TENANT, &[]).await;
        direct.push((p, code, body));
    }
    let mut c2 = counters(client, stack).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while c2["metadata-cache"].hits <= c1["metadata-cache"].hits
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(500)).await;
        c2 = counters(client, stack).await;
    }
    let mut keys = stack.mc.keys().await;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let next = stack.mc.keys().await;
        if next == keys {
            break;
        }
        keys = next;
    }
    Observed {
        direct,
        warm,
        repeat,
        c0,
        c1,
        c2,
        items_after_warm,
        keys,
    }
}

pub fn check_stack(label: &str, o: &Observed) -> Vec<String> {
    let mut errs = Vec::new();
    for (p, code, body) in &o.warm {
        if *code != 200 {
            errs.push(format!("[{label}] warm {p}: {code} {body}"));
        }
    }
    for ((p, wc, wb), (_, rc, rb)) in o.warm.iter().zip(&o.repeat) {
        if wc != rc || wb != rb {
            errs.push(format!(
                "[{label}] repeat differs for {p}:\n  warm:   {wc} {wb}\n  repeat: {rc} {rb}"
            ));
        }
    }
    for name in CACHES {
        let (a, b, c) = (&o.c0[name], &o.c1[name], &o.c2[name]);
        if b.requests - a.requests <= 0.0 {
            errs.push(format!(
                "[{label}] warm pass made no {name} requests ({a:?} -> {b:?})"
            ));
        }
        if b.sets - a.sets <= 0.0 {
            errs.push(format!(
                "[{label}] warm pass stored nothing in {name} ({a:?} -> {b:?})"
            ));
        }
        if c.hits - b.hits <= 0.0 {
            errs.push(format!(
                "[{label}] repeat pass had no {name} hits ({b:?} -> {c:?})"
            ));
        }
    }
    if o.items_after_warm == 0 {
        errs.push(format!(
            "[{label}] memcached holds no items after the warm pass"
        ));
    }
    errs
}

pub fn run() {
    let _permit = heavy_permit();
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let bucket = tmp.path().join("bucket");
        let now = now_ms();
        let base = (now - 3 * 24 * 3_600_000) / H2 * H2;
        let metas = seed(&bucket, base);
        write_bucket_index(&bucket, TENANT, &metas).await;
        let c = client();
        let mut errs = Vec::new();
        let mut observed = Vec::new();
        for which in [Impl::Go, Impl::Rust] {
            let stack = start_stack(which, tmp.path(), &bucket).await;
            let o = observe(&c, &stack, base).await;
            let e = check_stack(which.name(), &o);
            if !e.is_empty() {
                errs.extend(e);
                errs.push(format!("[{}] logs:\n{}", which.name(), stack.logs()));
            }
            stack.stop();
            observed.push(o);
        }
        let (go, rust) = (&observed[0], &observed[1]);
        for (((p, gc, gb), (_, rc, rb)), ((_, gqc, gqb), (_, rqc, rqb))) in go
            .warm
            .iter()
            .zip(&rust.warm)
            .zip(go.direct.iter().zip(&rust.direct))
        {
            if gc != rc || gb != rb {
                errs.push(format!(
                    "response differs for {p} (via query-frontend):\n  go:   {gc} {gb:?}\n  rust: {rc} {rb:?}\n  querier direct: go {gqc} {:?} / rust {rqc} {:?}",
                    gqb.ends_with('\n'),
                    rqb.ends_with('\n')
                ));
            }
        }
        // Invalidation lock keys live for Go's invalidationLockTTL (15s) after a population, so
        // whether one is still present depends on when the last bucket sync ran.
        let split = |keys: &BTreeSet<String>| -> (BTreeSet<String>, BTreeSet<String>) {
            keys.iter()
                .filter(|k| !k.ends_with(":lock"))
                .cloned()
                .partition(|k| is_store_gateway_key(k))
        };
        let ((gk, gfe), (rk, rfe)) = (split(&go.keys), split(&rust.keys));
        if gk != rk {
            let names = known_object_names(&metas);
            let explain = |k: &String| -> String {
                names
                    .iter()
                    .find(|(hashed, _)| k.contains(hashed.as_str()))
                    .map(|(_, name)| format!("{k} ({name})"))
                    .unwrap_or_else(|| k.clone())
            };
            errs.push(format!(
                "store-gateway memcached keys differ:\n  only go:   {:?}\n  only rust: {:?}",
                gk.difference(&rk).map(explain).collect::<Vec<_>>(),
                rk.difference(&gk).map(explain).collect::<Vec<_>>()
            ));
        }
        if gfe != rfe {
            errs.push(format!(
                "query-frontend results cache memcached keys differ:\n  go:   {gfe:?}\n  rust: {rfe:?}"
            ));
        }
        assert!(
            errs.is_empty(),
            "{} mismatches:\n{}",
            errs.len(),
            errs.join("\n")
        );
    });
}

/// (hashed caching-bucket object name, object name) for every object of the seeded blocks.
fn known_object_names(metas: &[mimir_storage::BlockMeta]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for tenant_obj in ["bucket-index.json.gz", "markers/", ""] {
        let name = format!("{TENANT}/{tenant_obj}");
        out.push((
            mimir_storage::tsdb_blocks::bucketcache::maybe_hash_name(&name),
            name,
        ));
    }
    for m in metas {
        for obj in [
            "meta.json",
            "index",
            "chunks/000001",
            "chunks/",
            "deletion-mark.json",
            "no-compact-mark.json",
            "",
        ] {
            let name = format!("{TENANT}/{}/{obj}", m.ulid);
            out.push((
                mimir_storage::tsdb_blocks::bucketcache::maybe_hash_name(&name),
                name,
            ));
        }
    }
    out
}

/// Key formats of pkg/storage/tsdb/bucketcache (caching bucket ops) and
/// pkg/storage/tsdb/indexcache/remote.go (postings, series, expanded postings, series for
/// postings, label names, label values).
fn is_store_gateway_key(k: &str) -> bool {
    const OPS: [&str; 5] = ["subrange:", "attrs:", "content:", "exists:", "iter:"];
    const INDEX: [&str; 6] = ["P2:", "S:", "E2:", "SP2:", "LN2:", "LV2:"];
    OPS.iter().chain(INDEX.iter()).any(|p| k.starts_with(p))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
