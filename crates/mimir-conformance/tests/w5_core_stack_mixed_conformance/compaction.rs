//! Test 3: split-and-merge compaction cross-engine. Identical buckets of overlapping 30m level-1
//! blocks for tenant-a and tenant-b are compacted by the Go and by the Rust compactor with
//! `compactor_split_and_merge_shards: 4`, `compactor_split_groups: 8`,
//! `block_ranges: [30m, 6h, 24h]` and `compaction_concurrency: 4`. The resulting blocks
//! (sources, time ranges, stats, `__compactor_shard_id__` external labels), deletion marks and
//! `bucket-index.json.gz` must be identical, and the Rust output read through a Go store-gateway
//! and Go querier (and the Go output through a Rust store-gateway and Rust querier) must return
//! exactly what Go returns for the uncompacted input.
//!
//! Upstream: pkg/compactor/split_merge_compactor.go, pkg/compactor/split_merge_grouper.go,
//! pkg/compactor/split_merge_planner.go, pkg/compactor/blocks_cleaner.go,
//! pkg/storage/tsdb/bucketindex/index.go.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant};

use mimir_conformance::twin::Impl;
use serde_json::{json, Value};

use super::blocks::{
    copy_dir, read_blocks, read_bucket_index_json, write_block, write_bucket_index, SeriesSpec,
};
use super::common::*;

const M30: i64 = 30 * 60_000;
const H24: i64 = 24 * 3_600_000;
pub const TENANTS: [&str; 2] = ["tenant-a", "tenant-b"];

/// Two overlapping blocks per 30m range: the first holds series 0..60, the second 30..90 (the
/// overlap carries identical samples, as from replicated ingesters), over 14 ranges (6h + 1h).
pub async fn seed(bucket: &Path, day: i64) {
    for (t, tenant) in TENANTS.iter().enumerate() {
        let per = if t == 0 { 90 } else { 45 };
        let mut metas = Vec::new();
        for r in 0..14i64 {
            let mint = day + r * M30;
            for (lo, hi) in [(0, per * 2 / 3), (per / 3, per)] {
                let series: Vec<SeriesSpec> = (lo..hi)
                    .map(|i| {
                        let labels = vec![
                            ("__name__".to_string(), "w5c_metric".to_string()),
                            ("tenant".to_string(), tenant.to_string()),
                            ("series".to_string(), format!("s{i:03}")),
                            ("job".to_string(), ["api", "db", "web"][i % 3].to_string()),
                        ];
                        let samples = (0..60)
                            .map(|k| (mint + k * 30_000, (r * 60 + k) as f64 + i as f64 * 0.25))
                            .collect();
                        (labels, samples)
                    })
                    .collect();
                metas.push(write_block(bucket, tenant, mint, mint + M30, &series));
            }
        }
        write_bucket_index(bucket, tenant, &metas).await;
    }
}

fn storage_layer(bucket: &Path, sync: &Path) -> String {
    format!(
        "blocks_storage:\n  backend: filesystem\n  filesystem:\n    dir: {}\n  bucket_store:\n    sync_dir: {}\n    sync_interval: 5s\ningester:\n  ring:\n    replication_factor: 1\n",
        bucket.display(),
        sync.display()
    )
}

fn compactor_layer(data: &Path) -> String {
    format!(
        r#"compactor:
  data_dir: {}
  block_ranges: [30m0s, 6h0m0s, 24h0m0s]
  compaction_concurrency: 4
  compaction_interval: 5s
  cleanup_interval: 3s
  first_level_compaction_wait_period: 0s
  sharding_ring:
    kvstore:
      store: inmemory
limits:
  compactor_split_and_merge_shards: 4
  compactor_split_groups: 8
"#,
        data.display()
    )
}

/// Block identity independent of the random ULIDs an engine assigns: its sorted source blocks
/// plus its compactor shard (the shards of one split job share their sources).
fn sources_key(meta: &Value) -> String {
    let mut s: Vec<String> = meta["compaction"]["sources"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    s.sort();
    format!(
        "{}|{}",
        s.join(","),
        meta["thanos"]["labels"]["__compactor_shard_id__"]
            .as_str()
            .unwrap_or("-")
    )
}

#[derive(Debug, Clone, PartialEq)]
pub struct BucketState {
    pub blocks: BTreeMap<String, Value>,
    pub index_blocks: BTreeMap<String, Value>,
    pub index_marks: BTreeSet<String>,
    pub index_block_keys: BTreeSet<Vec<String>>,
    pub index_top_keys: Vec<String>,
}

pub fn bucket_state(bucket: &Path, tenant: &str) -> Option<BucketState> {
    let dirs = read_blocks(bucket, tenant);
    let by_id: BTreeMap<String, String> = dirs
        .iter()
        .map(|(id, (meta, _))| (id.clone(), sources_key(meta)))
        .collect();
    let blocks = dirs
        .iter()
        .map(|(_, (meta, mark))| {
            (
                sources_key(meta),
                json!({
                    "minTime": meta["minTime"],
                    "maxTime": meta["maxTime"],
                    "stats": meta["stats"],
                    "level": meta["compaction"]["level"],
                    "parents": meta["compaction"]["parents"].as_array().map_or(0, Vec::len),
                    "labels": meta["thanos"]["labels"],
                    "source": meta["thanos"]["source"],
                    "marked": mark.is_some(),
                    "mark_details": mark.as_ref().map(|m| m["details"].clone()),
                }),
            )
        })
        .collect();
    let idx = read_bucket_index_json(bucket, tenant)?;
    let mut index_blocks = BTreeMap::new();
    let mut index_block_keys = BTreeSet::new();
    for b in idx["blocks"].as_array().cloned().unwrap_or_default() {
        let id = b["block_id"].as_str().unwrap_or_default().to_string();
        let key = by_id
            .get(&id)
            .cloned()
            .unwrap_or_else(|| format!("missing-dir:{id}"));
        let mut keys: Vec<String> = b
            .as_object()
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default();
        keys.sort();
        index_block_keys.insert(keys);
        let mut norm = b.clone();
        if let Some(o) = norm.as_object_mut() {
            o.remove("block_id");
            o.remove("uploaded_at");
        }
        index_blocks.insert(key, norm);
    }
    let index_marks = idx["block_deletion_marks"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|m| {
            let id = m["block_id"].as_str().unwrap_or_default();
            by_id
                .get(id)
                .cloned()
                .unwrap_or_else(|| format!("missing-dir:{id}"))
        })
        .collect();
    let mut index_top_keys: Vec<String> = idx
        .as_object()
        .map(|o| o.keys().cloned().collect())
        .unwrap_or_default();
    index_top_keys.sort();
    Some(BucketState {
        blocks,
        index_blocks,
        index_marks,
        index_block_keys,
        index_top_keys,
    })
}

fn consistent(s: &BucketState) -> bool {
    let marked: BTreeSet<String> = s
        .blocks
        .iter()
        .filter(|(_, v)| v["marked"] == json!(true))
        .map(|(k, _)| k.clone())
        .collect();
    s.blocks.keys().collect::<BTreeSet<_>>() == s.index_blocks.keys().collect::<BTreeSet<_>>()
        && marked == s.index_marks
}

/// Runs one compactor over `bucket` until two completed runs left a consistent, stable bucket
/// and bucket index for every tenant.
pub async fn compact(which: Impl, root: &Path, bucket: &Path) -> BTreeMap<String, BucketState> {
    let p = ports();
    let yaml = merged(&[
        &base_layer("compactor", "compactor-0", &p, p.memberlist),
        &storage_layer(
            bucket,
            &root.join(format!("{}-compactor-sync", which.name())),
        ),
        &compactor_layer(&root.join(format!("{}-compactor-data", which.name()))),
    ]);
    let node = boot(which, "compactor", root, &yaml, p, true).await;
    let c = client();
    let deadline = Instant::now() + Duration::from_secs(240);
    let mut last: Option<(BTreeMap<String, BucketState>, Instant)> = None;
    loop {
        let m = node.metrics(&c).await;
        let runs = metric_sum(&m, "cortex_compactor_runs_completed_total", &[]);
        let failed = metric_sum(&m, "cortex_compactor_runs_failed_total", &[]);
        assert_eq!(
            failed,
            0.0,
            "{} compaction run failed:\n{}",
            node.name,
            node.log_tail()
        );
        let states: BTreeMap<String, BucketState> = TENANTS
            .iter()
            .filter_map(|t| bucket_state(bucket, t).map(|s| (t.to_string(), s)))
            .collect();
        let ok = runs >= 2.0 && states.len() == TENANTS.len() && states.values().all(consistent);
        if ok {
            match &last {
                Some((prev, since)) if *prev == states => {
                    if since.elapsed() >= Duration::from_secs(8) {
                        node.stop();
                        return states;
                    }
                }
                _ => last = Some((states, Instant::now())),
            }
        } else {
            last = None;
        }
        assert!(
            Instant::now() < deadline,
            "{} never reached a stable compacted bucket (runs={runs}):\n{}",
            node.name,
            node.log_tail()
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

pub fn read_paths(day: i64) -> Vec<String> {
    let s = day / 1000;
    let end = s + 7 * 3600;
    let mut out = Vec::new();
    for q in [
        "count_over_time(w5c_metric[30m])",
        "sum_over_time(w5c_metric[30m])",
        "sum by (job) (w5c_metric)",
        "count(w5c_metric)",
    ] {
        out.push(format!(
            "/prometheus/api/v1/query_range?query={}&start={}&end={end}&step=1800",
            enc(q),
            s + 1800
        ));
    }
    out.push(format!(
        "/prometheus/api/v1/series?match[]={}&start={s}&end={end}",
        enc("{__name__=~\"w5c_.+\"}")
    ));
    out.push(format!(
        "/prometheus/api/v1/label/series/values?start={s}&end={end}"
    ));
    out
}

pub async fn read_through(
    which: Impl,
    root: &Path,
    bucket: &Path,
    name: &str,
    day: i64,
) -> BTreeMap<String, Vec<(String, u16, String)>> {
    let root = root.join(name);
    let gp = ports();
    let qp = ports();
    let gateway = boot(
        which,
        "store-gateway",
        &root,
        &merged(&[
            &base_layer("store-gateway", &format!("{name}-sg"), &gp, gp.memberlist),
            &storage_layer(bucket, &root.join("sg-sync")),
        ]),
        gp,
        true,
    )
    .await;
    let querier = boot(
        which,
        "querier",
        &root,
        &merged(&[
            &base_layer("querier", &format!("{name}-q"), &qp, gp.memberlist),
            &storage_layer(bucket, &root.join("q-sync")),
        ]),
        qp,
        true,
    )
    .await;
    let c = client();
    let mut out = BTreeMap::new();
    for tenant in TENANTS {
        let probe = format!(
            "/prometheus/api/v1/query?query={}&time={}",
            enc("count(w5c_metric)"),
            day / 1000 + 3600
        );
        let want = if tenant == "tenant-a" {
            "\"90\""
        } else {
            "\"45\""
        };
        eventually(
            "querier reading blocks through the store-gateway",
            Duration::from_secs(120),
            || {
                let (c, probe) = (c.clone(), probe.clone());
                let port = querier.p.http;
                async move {
                    let (code, body) = get(&c, port, &probe, tenant, &[]).await;
                    if code == 200 && body.contains(want) {
                        Ok(())
                    } else {
                        Err(format!("{code} {body}"))
                    }
                }
            },
            || {
                format!(
                    "querier:\n{}\nstore-gateway:\n{}",
                    querier.log_tail(),
                    gateway.log_tail()
                )
            },
        )
        .await;
        let mut res = Vec::new();
        for p in read_paths(day) {
            let (code, body) = get(&c, querier.p.http, &p, tenant, &[]).await;
            res.push((p, code, body));
        }
        out.insert(tenant.to_string(), res);
    }
    querier.stop();
    gateway.stop();
    out
}

pub fn run() {
    let _permit = heavy_permit();
    mimir_common::block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let input = tmp.path().join("input");
        let day = (now_ms() - 3 * H24) / H24 * H24;
        seed(&input, day).await;
        let go_bucket = tmp.path().join("bucket-go");
        let rust_bucket = tmp.path().join("bucket-rust");
        copy_dir(&input, &go_bucket);
        copy_dir(&input, &rust_bucket);
        let go = compact(Impl::Go, tmp.path(), &go_bucket).await;
        let rust = compact(Impl::Rust, tmp.path(), &rust_bucket).await;
        let mut errs = Vec::new();
        for tenant in TENANTS {
            let (g, r) = (&go[tenant], &rust[tenant]);
            let shards: BTreeSet<String> = g
                .blocks
                .values()
                .filter_map(|v| {
                    v["labels"]["__compactor_shard_id__"]
                        .as_str()
                        .map(str::to_string)
                })
                .collect();
            if shards.len() != 4 {
                errs.push(format!(
                    "[{tenant}] Go output does not carry 4 compactor shards: {shards:?}"
                ));
            }
            for (k, gv) in &g.blocks {
                match r.blocks.get(k) {
                    Some(rv) if rv == gv => {}
                    Some(rv) => errs.push(format!(
                        "[{tenant}] block from sources {k} differs:\n  go:   {gv}\n  rust: {rv}"
                    )),
                    None => errs.push(format!(
                        "[{tenant}] Rust compactor did not produce block from sources {k}: {gv}"
                    )),
                }
            }
            for (k, rv) in &r.blocks {
                if !g.blocks.contains_key(k) {
                    errs.push(format!("[{tenant}] Rust-only block from sources {k}: {rv}"));
                }
            }
            if g.index_blocks != r.index_blocks {
                errs.push(format!(
                    "[{tenant}] bucket-index blocks differ:\n  go:   {:?}\n  rust: {:?}",
                    g.index_blocks, r.index_blocks
                ));
            }
            if g.index_marks != r.index_marks {
                errs.push(format!(
                    "[{tenant}] bucket-index deletion marks differ:\n  go:   {:?}\n  rust: {:?}",
                    g.index_marks, r.index_marks
                ));
            }
            if g.index_block_keys != r.index_block_keys || g.index_top_keys != r.index_top_keys {
                errs.push(format!(
                    "[{tenant}] bucket-index JSON fields differ: go {:?} {:?} rust {:?} {:?}",
                    g.index_top_keys, g.index_block_keys, r.index_top_keys, r.index_block_keys
                ));
            }
        }
        let truth = read_through(Impl::Go, tmp.path(), &input, "read-input-go", day).await;
        let rust_out_go_read = read_through(
            Impl::Go,
            tmp.path(),
            &rust_bucket,
            "read-rust-output-go",
            day,
        )
        .await;
        let go_out_rust_read = read_through(
            Impl::Rust,
            tmp.path(),
            &go_bucket,
            "read-go-output-rust",
            day,
        )
        .await;
        for (label, got) in [
            (
                "Rust compactor output via Go store-gateway + Go querier",
                &rust_out_go_read,
            ),
            (
                "Go compactor output via Rust store-gateway + Rust querier",
                &go_out_rust_read,
            ),
        ] {
            for tenant in TENANTS {
                for ((p, tc, tb), (_, gc, gb)) in truth[tenant].iter().zip(&got[tenant]) {
                    if *tc != 200 {
                        errs.push(format!(
                            "[{tenant}] Go read of uncompacted input {p}: {tc} {tb}"
                        ));
                    }
                    if tc != gc || tb != gb {
                        errs.push(format!("[{label}] [{tenant}] {p}\n  input/go: {tc} {tb}\n  got:      {gc} {gb}"));
                    }
                }
            }
        }
        assert!(
            errs.is_empty(),
            "{} mismatches:\n{}",
            errs.len(),
            errs.join("\n")
        );
    });
}
