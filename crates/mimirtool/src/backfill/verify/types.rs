//! Ported from github.com/grafana/mimir/pkg/mimirtool/backfill/verify/verify.go.

use serde::{Deserialize, Serialize};
use ulid::Ulid;

pub const COMPACTOR_SHARD_ID_EXTERNAL_LABEL: &str = "__compactor_shard_id__";
pub const THANOS_TENANT_ID_EXTERNAL_LABEL: &str = "__tenant_id__";
pub const DEPRECATED_INGESTER_ID_EXTERNAL_LABEL: &str = "__ingester_id__";
pub const DEPRECATED_SHARD_ID_EXTERNAL_LABEL: &str = "__shard_id__";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockMeta {
    #[serde(default)]
    pub ulid: String,
    #[serde(rename = "minTime", default)]
    pub min_time: i64,
    #[serde(rename = "maxTime", default)]
    pub max_time: i64,
    #[serde(default)]
    pub version: i64,
    #[serde(default)]
    pub thanos: ThanosMeta,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThanosMeta {
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub files: Vec<FileMeta>,
    #[serde(default)]
    pub downsample: DownsampleMeta,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownsampleMeta {
    #[serde(default)]
    pub resolution: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileMeta {
    #[serde(rename = "rel_path", alias = "relPath", default)]
    pub rel_path: String,
    #[serde(rename = "size_bytes", alias = "sizeBytes", default)]
    pub size_bytes: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockRef {
    pub dir: String,
    pub meta: BlockMeta,
}

impl BlockRef {
    pub fn new(dir: String, meta: BlockMeta) -> Self {
        Self { dir, meta }
    }
}

pub fn deterministic_ulid(seed: u64) -> String {
    ulid::Ulid::from_parts(seed, 0).to_string()
}

pub fn read_meta_from_dir(dir: &str) -> Result<BlockMeta, String> {
    let path = std::path::Path::new(dir).join("meta.json");
    let content = std::fs::read(&path).map_err(|err| format!("failed to read meta.json: {err}"))?;
    let meta: mimir_storage::shipper::BlockMeta = serde_json::from_slice(&content)
        .map_err(|err| format!("failed to read meta.json: {err}"))?;
    if meta.version != 1 {
        return Err(format!("unexpected meta file version {}", meta.version));
    }
    Ok(BlockMeta::from_storage(meta))
}

impl BlockMeta {
    pub fn from_storage(meta: mimir_storage::shipper::BlockMeta) -> Self {
        Self {
            ulid: meta.ulid.to_string(),
            min_time: meta.min_time,
            max_time: meta.max_time,
            version: meta.version as i64,
            thanos: ThanosMeta {
                labels: meta.thanos.labels,
                files: meta
                    .thanos
                    .files
                    .into_iter()
                    .map(|file| FileMeta {
                        rel_path: file.rel_path,
                        size_bytes: file.size_bytes,
                    })
                    .collect(),
                downsample: DownsampleMeta {
                    resolution: meta.thanos.downsample.resolution,
                },
            },
        }
    }

    pub fn to_storage(&self) -> mimir_storage::shipper::BlockMeta {
        mimir_storage::shipper::BlockMeta {
            ulid: Ulid::from_string(&self.ulid).unwrap_or_else(|_| Ulid::nil()),
            min_time: self.min_time,
            max_time: self.max_time,
            version: self.version as i32,
            stats: Default::default(),
            compaction: Default::default(),
            out_of_order: false,
            thanos: mimir_storage::shipper::ThanosMeta {
                labels: self.thanos.labels.clone(),
                files: self
                    .thanos
                    .files
                    .iter()
                    .map(|file| mimir_storage::shipper::BlockFile {
                        rel_path: file.rel_path.clone(),
                        size_bytes: file.size_bytes,
                    })
                    .collect(),
                downsample: mimir_storage::shipper::ThanosDownsample {
                    resolution: self.thanos.downsample.resolution,
                },
                ..Default::default()
            },
        }
    }
}
