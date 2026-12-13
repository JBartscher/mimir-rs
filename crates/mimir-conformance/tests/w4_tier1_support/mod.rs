//! Shared serde contracts for the Wave 4 Tier-1 Go oracle harness.
//!
//! Field names mirror tests/go-oracle/w4_tier1*.go exactly so the same JSON
//! can be replayed against Go and compared to Rust implementations.

#![allow(dead_code)]

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};

pub fn null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

pub use mimir_conformance::oracle::invoke_oracle;

pub fn oracle_bin_ready() {
    mimir_conformance::oracle::ensure_go_oracle_built()
        .expect("go-oracle and go-mimir must build");
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct LabelJson {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MatcherJson {
    #[serde(rename = "type")]
    pub match_type: i64,
    pub name: String,
    pub pattern: String,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CacheKeyReq {
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub user_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub block_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(default, deserialize_with = "null_default")]
    pub value: String,
    #[serde(default, deserialize_with = "null_default")]
    pub label_name: String,
    #[serde(default, deserialize_with = "null_default")]
    pub matchers_key: String,
    #[serde(default, deserialize_with = "null_default")]
    pub strategy: String,
    #[serde(default, deserialize_with = "null_default")]
    pub postings_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_index: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_count: Option<u64>,
    #[serde(default, deserialize_with = "null_default")]
    pub postings: Vec<u64>,
    #[serde(default, deserialize_with = "null_default")]
    pub matchers: Vec<MatcherJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub start: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub end: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub recursive: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CacheKeyResp {
    #[serde(default, deserialize_with = "null_default")]
    pub key: String,
    #[serde(default, deserialize_with = "null_default")]
    pub label_id_b64: String,
    #[serde(default, deserialize_with = "null_default")]
    pub label_len: usize,
    #[serde(default, deserialize_with = "null_default")]
    pub error: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CompressionReq {
    pub values: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CompressionResp {
    #[serde(default, deserialize_with = "null_default")]
    pub snappy_b64: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub decoded: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub error: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct BucketBlockJson {
    pub block_id: String,
    pub min_time: i64,
    pub max_time: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub segments_format: String,
    #[serde(default, deserialize_with = "null_default")]
    pub segments_num: i32,
    #[serde(default, deserialize_with = "null_default")]
    pub uploaded_at: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub compactor_shard_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub source: String,
    #[serde(default, deserialize_with = "null_default")]
    pub compaction_level: i32,
    #[serde(default, deserialize_with = "null_default")]
    pub out_of_order: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub num_series: u64,
    #[serde(default, deserialize_with = "null_default")]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct BucketMarkJson {
    pub block_id: String,
    pub deletion_time: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct BucketIndexReq {
    pub dir: String,
    pub user_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub version: i32,
    #[serde(default, deserialize_with = "null_default")]
    pub updated_at: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub blocks: Vec<BucketBlockJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub marks: Vec<BucketMarkJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub tenant_mark: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub tenant_finished: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct BucketIndexResp {
    #[serde(default, deserialize_with = "null_default")]
    pub version: i32,
    #[serde(default, deserialize_with = "null_default")]
    pub updated_at: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub blocks: Vec<BucketBlockJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub marks: Vec<BucketMarkJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub block_ulids: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub mark_ulids: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub tenant_mark: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub tenant_finished: Option<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub index_path: String,
    #[serde(default, deserialize_with = "null_default")]
    pub gzip_name: String,
    #[serde(default, deserialize_with = "null_default")]
    pub raw_json: String,
    #[serde(default, deserialize_with = "null_default")]
    pub thanos_meta: Vec<ThanosMetaJson>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct ThanosMetaJson {
    pub block_id: String,
    pub min_time: i64,
    pub max_time: i64,
    pub version: i32,
    pub num_series: u64,
    pub level: i32,
    #[serde(default, deserialize_with = "null_default")]
    pub hints: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub source: String,
    #[serde(default, deserialize_with = "null_default")]
    pub segment_files: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TimestampJson {
    pub seconds: i64,
    pub nanos: i32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ReceiverJson {
    pub group_name: String,
    pub integration: String,
    pub idx: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ReceiverDataJson {
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub str: String,
    #[serde(default, deserialize_with = "null_default")]
    pub int: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub double: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct NflogEntryJson {
    pub group_key_b64: String,
    #[serde(default, deserialize_with = "null_default")]
    pub receiver: Option<ReceiverJson>,
    pub group_hash_b64: String,
    #[serde(default, deserialize_with = "null_default")]
    pub resolved: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub timestamp: Option<TimestampJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub firing_alerts: Vec<u64>,
    #[serde(default, deserialize_with = "null_default")]
    pub resolved_alerts: Vec<u64>,
    #[serde(default, deserialize_with = "null_default")]
    pub receiver_data: BTreeMap<String, ReceiverDataJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MeshEntryJson {
    #[serde(default, deserialize_with = "null_default")]
    pub entry: Option<NflogEntryJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub expires_at: Option<TimestampJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct CommentJson {
    pub author: String,
    pub comment: String,
    #[serde(default, deserialize_with = "null_default")]
    pub timestamp: Option<TimestampJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct SilenceJson {
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub matchers: Vec<MatcherJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub starts_at: Option<TimestampJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub ends_at: Option<TimestampJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub updated_at: Option<TimestampJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub comments: Vec<CommentJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub created_by: String,
    #[serde(default, deserialize_with = "null_default")]
    pub comment: String,
    #[serde(default, deserialize_with = "null_default")]
    pub annotations: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub matcher_sets: Vec<MatcherSetJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub receiver_matcher_sets: Vec<MatcherSetJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MatcherSetJson {
    #[serde(default, deserialize_with = "null_default")]
    pub matchers: Vec<MatcherJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct MeshSilenceJson {
    #[serde(default, deserialize_with = "null_default")]
    pub silence: Option<SilenceJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub expires_at: Option<TimestampJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct PartJson {
    pub key: String,
    pub data_b64: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct FullStateJson {
    #[serde(default, deserialize_with = "null_default")]
    pub parts: Vec<PartJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct HistogramJson {
    #[serde(default, deserialize_with = "null_default")]
    pub timestamp_ms: i64,
    #[serde(rename = "st", default)]
    pub st: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub schema: i32,
    #[serde(default, deserialize_with = "null_default")]
    pub zero_threshold: f64,
    #[serde(default, deserialize_with = "null_default")]
    pub zero_count_float: f64,
    #[serde(default, deserialize_with = "null_default")]
    pub count_float: f64,
    #[serde(default, deserialize_with = "null_default")]
    pub sum: f64,
    #[serde(default, deserialize_with = "null_default")]
    pub reset_hint: u32,
    #[serde(default, deserialize_with = "null_default")]
    pub is_float: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub positive_spans: Vec<SpanJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub positive_counts: Vec<f64>,
    #[serde(default, deserialize_with = "null_default")]
    pub negative_spans: Vec<SpanJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub negative_counts: Vec<f64>,
    #[serde(default, deserialize_with = "null_default")]
    pub custom_values: Vec<f64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct SpanJson {
    pub offset: i32,
    pub length: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ChunkSampleJson {
    #[serde(rename = "t", default)]
    pub t: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub v: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PromSeriesJson {
    pub labels: Vec<LabelJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub samples: Vec<ChunkSampleJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub histograms: Vec<HistogramJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PromQueryJson {
    pub expr: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub instant: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub delayed_name_removal: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct PromRequest {
    pub engine: String,
    #[serde(default, deserialize_with = "null_default")]
    pub series: Vec<PromSeriesJson>,
    pub queries: Vec<PromQueryJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct PromSampleJson {
    #[serde(default, deserialize_with = "null_default")]
    pub metric: BTreeMap<String, String>,
    pub t: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub f: String,
    #[serde(default, deserialize_with = "null_default")]
    pub h: Option<HistogramJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub drop_name: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct PromSeriesResultJson {
    #[serde(default, deserialize_with = "null_default")]
    pub metric: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub floats: Vec<ChunkSampleJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub hists: Vec<HistogramJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub drop_name: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PromQueryResultJson {
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub error: String,
    #[serde(default, deserialize_with = "null_default")]
    pub warnings: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub infos: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub vector: Vec<PromSampleJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub matrix: Vec<PromSeriesResultJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub scalar: Option<PromSampleJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub string: Option<PromSampleJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PromResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub results: Vec<PromQueryResultJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AlertmanagerReq {
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub nflog_entry: Option<NflogEntryJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub mesh_entry: Option<MeshEntryJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub silence: Option<SilenceJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub mesh_silence: Option<MeshSilenceJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub full_state: Option<FullStateJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub update_status: Option<i32>,
    #[serde(default, deserialize_with = "null_default")]
    pub update_error: String,
    #[serde(default, deserialize_with = "null_default")]
    pub read_status: Option<i32>,
    #[serde(default, deserialize_with = "null_default")]
    pub read_error: String,
    #[serde(default, deserialize_with = "null_default")]
    pub read_state: Option<FullStateJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub data_b64: String,
    #[serde(default, deserialize_with = "null_default")]
    pub zero_time: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub zero_time_unix_nanos: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct AlertmanagerResp {
    #[serde(default, deserialize_with = "null_default")]
    pub data_b64: String,
    #[serde(default, deserialize_with = "null_default")]
    pub decoded: Option<AlertmanagerReq>,
    #[serde(default, deserialize_with = "null_default")]
    pub error: String,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct IndexSeriesJson {
    pub ref_id: u64,
    pub labels: Vec<LabelJson>,
    #[serde(default, deserialize_with = "null_default")]
    pub chunks: Vec<IndexChunkJson>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct IndexChunkJson {
    pub ref_id: u64,
    pub min_time: i64,
    pub max_time: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct IndexWriteReq {
    pub path: String,
    pub series: Vec<IndexSeriesJson>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct IndexWriteResp {
    #[serde(default)]
    pub version: i32,
    #[serde(default)]
    pub symbols: usize,
    #[serde(default)]
    pub series: usize,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub error: String,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct IndexHeaderWriteReq {
    pub dir: String,
    pub block_id: String,
    #[serde(default)]
    pub version: i32,
    #[serde(default)]
    pub sparse: bool,
    #[serde(default)]
    pub sparse_factor: i64,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct IndexHeaderWriteResp {
    #[serde(default)]
    pub index_path: String,
    #[serde(default)]
    pub header_path: String,
    #[serde(default)]
    pub sparse_path: String,
    #[serde(default)]
    pub error: String,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct IndexHeaderReadReq {
    pub index_header_path: String,
    #[serde(default)]
    pub index_path: String,
    #[serde(default)]
    pub sparse_path: String,
    #[serde(default)]
    pub sparse_factor: i64,
    #[serde(default)]
    pub symbol_ids: Vec<u32>,
    #[serde(default)]
    pub postings: Vec<LabelJson>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct IndexHeaderReadResp {
    #[serde(default)]
    pub version: i32,
    #[serde(default, deserialize_with = "null_default")]
    pub symbols: std::collections::BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub symbol_errors: std::collections::BTreeMap<String, String>,
    #[serde(default, deserialize_with = "null_default")]
    pub label_names: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub label_values: std::collections::BTreeMap<String, Vec<String>>,
    #[serde(default, deserialize_with = "null_default")]
    pub postings: std::collections::BTreeMap<String, [i64; 2]>,
    #[serde(default, deserialize_with = "null_default")]
    pub missing_postings: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SparseReadReq {
    pub sparse_path: String,
    #[serde(default)]
    pub sparse_factor: i64,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct SparseReadResp {
    #[serde(default)]
    pub symbols_count: usize,
    #[serde(default, deserialize_with = "null_default")]
    pub symbol_offsets: Vec<i64>,
    #[serde(default, deserialize_with = "null_default")]
    pub postings: std::collections::BTreeMap<String, SparsePostingJson>,
    #[serde(default)]
    pub sampling_factor: i64,
    #[serde(default)]
    pub error: String,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
pub struct SparsePostingJson {
    #[serde(default, deserialize_with = "null_default")]
    pub offsets: Vec<SparseOffsetJson>,
    #[serde(default)]
    pub last_val_offset: i64,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
pub struct SparseOffsetJson {
    pub value: String,
    pub table_off: i64,
}
