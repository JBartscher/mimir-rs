//! Read consistency offsets injection.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/read_consistency.go.

use std::collections::HashMap;
use std::sync::Arc;

use mimir_storage::ingest::{PartitionOffsets, PartitionsOffsets, StrongReadConsistencyMetrics};
use prometheus::Registry;

use super::codec::{
    READ_CONSISTENCY_EVENTUAL, READ_CONSISTENCY_OFFSETS_HEADER, READ_CONSISTENCY_STRONG,
};
use super::limits::Limits;
use super::roundtrip::{MiddlewareError, RoundTripper};

pub const QUERY_FRONTEND_COMPONENT: &str = "query-frontend";

pub trait ReadConsistencyOffsetsReader: Send + Sync {
    fn wait_next_encoded_offsets(&self) -> Result<String, String>;
    fn topics(&self) -> Vec<String>;
}

pub fn encode_offsets_v1(offsets: &HashMap<i32, i64>) -> String {
    if offsets.is_empty() {
        return String::new();
    }
    let mut parts: Vec<String> = offsets
        .iter()
        .map(|(partition, offset)| format!("{partition}:{offset}"))
        .collect();
    parts.sort();
    format!("v1={}", parts.join(","))
}

pub fn encode_offsets_v2(offsets: &HashMap<usize, PartitionsOffsets>) -> String {
    let mut entries: Vec<String> = Vec::new();
    for (read_compartment, partitions) in offsets {
        for (partition, cluster_offsets) in partitions {
            let mut values = Vec::new();
            for cluster in 0..cluster_offsets.num_kafka_clusters() {
                values.push(cluster_offsets.for_kafka_cluster(cluster).to_string());
            }
            entries.push(format!(
                "{read_compartment}/{partition}:{}",
                values.join(";")
            ));
        }
    }
    if entries.is_empty() {
        return String::new();
    }
    entries.sort();
    format!("v2={}", entries.join(","))
}

pub struct EncodedOffsets(pub String);

impl EncodedOffsets {
    pub fn lookup(&self, read_compartment: usize, partition_id: i32) -> Option<PartitionOffsets> {
        if let Some(body) = self.0.strip_prefix("v1=") {
            if read_compartment != 0 {
                return None;
            }
            for entry in body.split(',') {
                let (partition, offset) = entry.split_once(':')?;
                if partition.parse::<i32>().ok()? == partition_id {
                    return Some(PartitionOffsets::new_single_cluster(
                        offset.parse::<i64>().ok()?,
                    ));
                }
            }
            return None;
        }
        if let Some(body) = self.0.strip_prefix("v2=") {
            let key = format!("{read_compartment}/{partition_id}:");
            let entry = body.split(',').find(|entry| entry.starts_with(&key))?;
            let offsets = &entry[key.len()..];
            let values: Option<Vec<i64>> = offsets
                .split(';')
                .map(|value| value.parse::<i64>().ok())
                .collect();
            return Some(PartitionOffsets::new_multi_cluster(values?));
        }
        None
    }
}

pub struct SingleClusterReadConsistencyOffsetsReader<F> {
    topic: String,
    fetch: F,
}

impl<F> SingleClusterReadConsistencyOffsetsReader<F>
where
    F: Fn() -> Result<HashMap<i32, i64>, String> + Send + Sync,
{
    pub fn new(topic: impl Into<String>, fetch: F) -> Self {
        Self {
            topic: topic.into(),
            fetch,
        }
    }
}

impl<F> ReadConsistencyOffsetsReader for SingleClusterReadConsistencyOffsetsReader<F>
where
    F: Fn() -> Result<HashMap<i32, i64>, String> + Send + Sync,
{
    fn wait_next_encoded_offsets(&self) -> Result<String, String> {
        (self.fetch)().map(|offsets| encode_offsets_v1(&offsets))
    }

    fn topics(&self) -> Vec<String> {
        vec![self.topic.clone()]
    }
}

pub struct MultiClusterReadConsistencyOffsetsReader<F> {
    topics: Vec<String>,
    fetch: F,
}

impl<F> MultiClusterReadConsistencyOffsetsReader<F>
where
    F: Fn() -> Result<HashMap<String, PartitionsOffsets>, String> + Send + Sync,
{
    pub fn new(topics: Vec<String>, fetch: F) -> Self {
        Self { topics, fetch }
    }
}

impl<F> ReadConsistencyOffsetsReader for MultiClusterReadConsistencyOffsetsReader<F>
where
    F: Fn() -> Result<HashMap<String, PartitionsOffsets>, String> + Send + Sync,
{
    fn wait_next_encoded_offsets(&self) -> Result<String, String> {
        let offsets_by_topic = (self.fetch)()?;
        let mut by_read_compartment = HashMap::new();
        for (read_compartment, topic) in self.topics.iter().enumerate() {
            by_read_compartment.insert(
                read_compartment,
                offsets_by_topic.get(topic).cloned().unwrap_or_default(),
            );
        }
        Ok(encode_offsets_v2(&by_read_compartment))
    }

    fn topics(&self) -> Vec<String> {
        self.topics.clone()
    }
}

pub fn get_default_read_consistency(tenant_ids: &[String], limits: &dyn Limits) -> String {
    for tenant_id in tenant_ids {
        if limits.ingest_storage_read_consistency(tenant_id) == READ_CONSISTENCY_STRONG {
            return READ_CONSISTENCY_STRONG.to_string();
        }
    }
    READ_CONSISTENCY_EVENTUAL.to_string()
}

pub fn read_consistency_metrics_topic_label(topics: &[String]) -> String {
    if topics.len() == 1 {
        return topics[0].clone();
    }
    "mixed".to_string()
}

pub fn new_read_consistency_metrics(
    reg: Option<&Registry>,
    offsets_reader: &dyn ReadConsistencyOffsetsReader,
) -> StrongReadConsistencyMetrics {
    let topics = [read_consistency_metrics_topic_label(
        &offsets_reader.topics(),
    )];
    let topic_refs: Vec<&str> = topics.iter().map(String::as_str).collect();
    StrongReadConsistencyMetrics::new(reg, QUERY_FRONTEND_COMPONENT, &topic_refs)
}

pub(crate) struct ReadConsistencyFence {
    offsets_reader: Arc<dyn ReadConsistencyOffsetsReader>,
    limits: Arc<dyn Limits>,
    metrics: StrongReadConsistencyMetrics,
}

impl ReadConsistencyFence {
    pub(crate) fn new(
        offsets_reader: Arc<dyn ReadConsistencyOffsetsReader>,
        limits: Arc<dyn Limits>,
        metrics: StrongReadConsistencyMetrics,
    ) -> Self {
        Self {
            offsets_reader,
            limits,
            metrics,
        }
    }

    pub(crate) fn offsets(
        &self,
        tenants: &[String],
        requested: Option<&str>,
    ) -> Result<Option<http::HeaderValue>, MiddlewareError> {
        if tenants.is_empty() {
            return Err(MiddlewareError::bad_data("no org id"));
        }
        let strong = match requested {
            Some(READ_CONSISTENCY_STRONG) => true,
            Some(READ_CONSISTENCY_EVENTUAL) => false,
            _ => {
                get_default_read_consistency(tenants, self.limits.as_ref())
                    == READ_CONSISTENCY_STRONG
            }
        };
        if !strong {
            return Ok(None);
        }
        let topics = self.offsets_reader.topics();
        let topic = read_consistency_metrics_topic_label(&topics);
        self.metrics
            .requests
            .with_label_values(&["false", &topic])
            .inc();
        let start = std::time::Instant::now();
        let encoded = self.offsets_reader.wait_next_encoded_offsets();
        self.metrics
            .latency
            .with_label_values(&[&topic])
            .observe(start.elapsed().as_secs_f64());
        let encoded = encoded.map_err(|err| {
            self.metrics.failures.with_label_values(&[&topic]).inc();
            MiddlewareError::internal(format!(
                "wait for last produced offsets of topics {topics:?}: {err}"
            ))
        })?;
        http::HeaderValue::from_str(&encoded)
            .map(Some)
            .map_err(|err| {
                MiddlewareError::internal(format!("invalid read consistency offsets header: {err}"))
            })
    }
}

pub struct ReadConsistencyRoundTripper {
    next: Arc<dyn RoundTripper>,
    fence: ReadConsistencyFence,
}

impl ReadConsistencyRoundTripper {
    pub fn new(
        next: Arc<dyn RoundTripper>,
        offsets_reader: Arc<dyn ReadConsistencyOffsetsReader>,
        limits: Arc<dyn Limits>,
        metrics: StrongReadConsistencyMetrics,
    ) -> Self {
        Self {
            next,
            fence: ReadConsistencyFence::new(offsets_reader, limits, metrics),
        }
    }

    pub fn round_trip(
        &self,
        req: &mut http::Request<Vec<u8>>,
        tenant_ids: &[String],
        requested_consistency: Option<&str>,
    ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
        if let Some(offsets) = self.fence.offsets(tenant_ids, requested_consistency)? {
            req.headers_mut()
                .append(READ_CONSISTENCY_OFFSETS_HEADER, offsets);
        }
        self.next.round_trip(req)
    }
}
