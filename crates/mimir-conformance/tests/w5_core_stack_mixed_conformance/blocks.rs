//! Block-storage fixtures for the W5 core-stack suite: Prometheus TSDB blocks written with the
//! Rust block writer (pkg/storage/tsdb/block layout + `meta.json` thanos section), the bucket
//! index (`bucket-index.json.gz`, pkg/storage/tsdb/bucketindex) and readers for both.

use std::collections::BTreeMap;
use std::path::Path;

use mimir_storage::tsdb_blocks::bucketindex::{self, Blocks, Index};
use mimir_storage::{gather_file_stats, BlockMeta};
use serde_json::Value;

pub type SeriesSpec = (Vec<(String, String)>, Vec<(i64, f64)>);

/// Writes one block with `series` into `bucket/<tenant>/<ulid>` and returns its meta.
pub fn write_block(
    bucket: &Path,
    tenant: &str,
    mint: i64,
    maxt: i64,
    series: &[SeriesSpec],
) -> BlockMeta {
    let series = series
        .iter()
        .map(|(labels, samples)| {
            let mut chunks = Vec::new();
            for part in samples.chunks(120) {
                let mut chunk = mimir_tsdb::chunkenc::XorChunk::new();
                {
                    let mut app = chunk.appender().unwrap();
                    for &(t, v) in part {
                        app.append(0, t, v).unwrap();
                    }
                }
                chunks.push(mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: 0,
                    min_time: part[0].0,
                    max_time: part[part.len() - 1].0,
                    chunk: Some(mimir_tsdb::chunkenc::EncodedChunk::Xor(chunk)),
                });
            }
            let mut sorted = labels.clone();
            sorted.sort();
            mimir_tsdb::compact::CompactionSeries {
                labels: mimir_tsdb::labels::Labels::from_pairs(
                    sorted.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                ),
                chunks,
                tombstones: Vec::new(),
            }
        })
        .collect();
    let tenant_dir = bucket.join(tenant);
    std::fs::create_dir_all(&tenant_dir).unwrap();
    let meta = mimir_tsdb::compact::write_block_from_series(
        &tenant_dir,
        mint,
        maxt,
        series,
        mimir_tsdb::block::BlockMetaCompaction::default(),
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let dir = tenant_dir.join(meta.ulid.to_string());
    let mut meta = BlockMeta::read_from_dir(&dir).unwrap();
    meta.thanos.files = gather_file_stats(&dir).unwrap();
    meta.write_to_dir(&dir).unwrap();
    meta
}

pub async fn write_bucket_index(bucket: &Path, tenant: &str, metas: &[BlockMeta]) {
    let index = Index {
        version: bucketindex::INDEX_VERSION_2,
        blocks: Blocks(
            metas
                .iter()
                .map(bucketindex::block_from_thanos_meta)
                .collect(),
        ),
        block_deletion_marks: Default::default(),
        updated_at: super::common::now_ms() / 1000,
    };
    let bkt = mimir_storage::BucketClient::new_filesystem(bucket).unwrap();
    bucketindex::write_index(&bkt, tenant, &index)
        .await
        .unwrap();
}

/// Decodes `<tenant>/bucket-index.json.gz` as raw JSON (gzip via the system tool, so neither
/// engine's parser sits between the bytes and the assertion).
pub fn read_bucket_index_json(bucket: &Path, tenant: &str) -> Option<Value> {
    let path = bucket.join(tenant).join("bucket-index.json.gz");
    if !path.exists() {
        return None;
    }
    let out = std::process::Command::new("gzip")
        .arg("-dc")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "gzip -dc {}: {:?}",
        path.display(),
        out
    );
    Some(serde_json::from_slice(&out.stdout).unwrap())
}

/// Every block directory of a tenant: ulid -> (meta.json, deletion-mark.json if present).
pub fn read_blocks(bucket: &Path, tenant: &str) -> BTreeMap<String, (Value, Option<Value>)> {
    let mut out = BTreeMap::new();
    let Ok(rd) = std::fs::read_dir(bucket.join(tenant)) else {
        return out;
    };
    for e in rd.flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if ulid::Ulid::from_string(&name).is_err() {
            continue;
        }
        let Ok(meta) = std::fs::read(e.path().join("meta.json")) else {
            continue;
        };
        let meta: Value = serde_json::from_slice(&meta).unwrap();
        let mark = std::fs::read(e.path().join("deletion-mark.json"))
            .ok()
            .map(|b| serde_json::from_slice(&b).unwrap());
        out.insert(name, (meta, mark));
    }
    out
}

pub fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for e in std::fs::read_dir(src).unwrap().flatten() {
        let to = dst.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to);
        } else {
            std::fs::copy(e.path(), &to).unwrap();
        }
    }
}
