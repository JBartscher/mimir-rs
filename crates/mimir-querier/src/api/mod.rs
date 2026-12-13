//! Ported from github.com/grafana/mimir/pkg/querier/api/api.go and consistency.go

use std::collections::{BTreeMap, HashMap};

use mimir_storage::ingest::PartitionOffsets;

pub const READ_CONSISTENCY_HEADER: &str = "X-Read-Consistency";
pub const READ_CONSISTENCY_OFFSETS_HEADER: &str = "X-Read-Consistency-Offsets";
pub const READ_CONSISTENCY_MAX_DELAY_HEADER: &str = "X-Read-Consistency-Max-Delay";
pub const READ_CONSISTENCY_STRONG: &str = "strong";
pub const READ_CONSISTENCY_EVENTUAL: &str = "eventual";
pub const READ_CONSISTENCIES: [&str; 2] = [READ_CONSISTENCY_STRONG, READ_CONSISTENCY_EVENTUAL];

pub const CONSISTENCY_LEVEL_GRPC_MD_KEY: &str = "__consistency_level__";
pub const CONSISTENCY_OFFSETS_GRPC_MD_KEY: &str = "__consistency_offsets__";
pub const CONSISTENCY_MAX_DELAY_GRPC_MD_KEY: &str = "__consistency_max_delay__";

pub const CONTENT_TYPE_REMOTE_READ_STREAMED_CHUNKS: &str =
    "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse";
pub const CONTENT_TYPE_ACTIVE_SERIES_FRAMED: &str = "application/vnd.mimir.active-series-framed";
pub const MAX_ACTIVE_SERIES_FRAME_SIZE: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadConsistencyContext {
    pub level: Option<String>,
    pub offsets: Option<EncodedOffsets>,
    pub max_delay: Option<std::time::Duration>,
}

pub fn is_valid_read_consistency(level: &str) -> bool {
    READ_CONSISTENCIES.contains(&level)
}

pub fn is_valid_read_consistency_max_delay(delay: std::time::Duration) -> bool {
    !delay.is_zero()
}

pub fn context_with_read_consistency_level(level: &str) -> ReadConsistencyContext {
    ReadConsistencyContext {
        level: Some(level.to_string()),
        ..Default::default()
    }
}

pub fn context_with_read_consistency_encoded_offsets(
    offsets: EncodedOffsets,
) -> ReadConsistencyContext {
    ReadConsistencyContext {
        offsets: Some(offsets),
        ..Default::default()
    }
}

pub fn context_with_read_consistency_max_delay(
    delay: std::time::Duration,
) -> ReadConsistencyContext {
    ReadConsistencyContext {
        max_delay: Some(delay),
        ..Default::default()
    }
}

pub fn context_with_read_consistency_max_delay_string(
    delay: &str,
) -> Result<ReadConsistencyContext, String> {
    parse_go_duration(delay).map(context_with_read_consistency_max_delay)
}

pub fn read_consistency_level_from_context(ctx: &ReadConsistencyContext) -> (String, bool) {
    match &ctx.level {
        Some(level) if is_valid_read_consistency(level) => (level.clone(), true),
        _ => (String::new(), false),
    }
}

pub fn read_consistency_encoded_offsets_from_context(
    ctx: &ReadConsistencyContext,
) -> (EncodedOffsets, bool) {
    match &ctx.offsets {
        Some(offsets) => (offsets.clone(), true),
        None => (EncodedOffsets::default(), false),
    }
}

pub fn read_consistency_max_delay_from_context(
    ctx: &ReadConsistencyContext,
) -> (std::time::Duration, bool) {
    match ctx.max_delay {
        Some(delay) if is_valid_read_consistency_max_delay(delay) => (delay, true),
        _ => (std::time::Duration::ZERO, false),
    }
}

fn header_get_ci<'a>(headers: &'a HashMap<String, String>, target: &str) -> Option<&'a String> {
    headers
        .get(target)
        .or_else(|| {
            headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(target))
                .map(|(_, v)| v)
        })
}

pub fn consistency_extract(ctx: &mut ReadConsistencyContext, headers: &HashMap<String, String>) {
    if let Some(level) = header_get_ci(headers, READ_CONSISTENCY_HEADER) {
        if is_valid_read_consistency(level) {
            ctx.level = Some(level.clone());
        }
    }
    if let Some(offsets) = header_get_ci(headers, READ_CONSISTENCY_OFFSETS_HEADER) {
        if !offsets.is_empty() {
            ctx.offsets = Some(EncodedOffsets(offsets.clone()));
        }
    }
    if let Some(delay) = header_get_ci(headers, READ_CONSISTENCY_MAX_DELAY_HEADER) {
        if let Ok(parsed) = parse_go_duration(delay) {
            ctx.max_delay = Some(parsed);
        }
    }
}

pub fn consistency_inject(ctx: &ReadConsistencyContext, headers: &mut HashMap<String, String>) {
    if let (level, true) = read_consistency_level_from_context(ctx) {
        headers.insert(READ_CONSISTENCY_HEADER.to_string(), level);
    }
    if let (delay, true) = read_consistency_max_delay_from_context(ctx) {
        headers.insert(
            READ_CONSISTENCY_MAX_DELAY_HEADER.to_string(),
            format_go_duration(delay),
        );
    }
}

pub fn client_metadata(ctx: &ReadConsistencyContext) -> HashMap<String, String> {
    let mut metadata = HashMap::new();
    if let (level, true) = read_consistency_level_from_context(ctx) {
        metadata.insert(CONSISTENCY_LEVEL_GRPC_MD_KEY.to_string(), level);
    }
    if let (offsets, true) = read_consistency_encoded_offsets_from_context(ctx) {
        metadata.insert(CONSISTENCY_OFFSETS_GRPC_MD_KEY.to_string(), offsets.0);
    }
    if let (delay, true) = read_consistency_max_delay_from_context(ctx) {
        metadata.insert(
            CONSISTENCY_MAX_DELAY_GRPC_MD_KEY.to_string(),
            format_go_duration(delay),
        );
    }
    metadata
}

pub fn server_metadata(ctx: &mut ReadConsistencyContext, metadata: &HashMap<String, String>) {
    if let Some(level) = metadata.get(CONSISTENCY_LEVEL_GRPC_MD_KEY) {
        if is_valid_read_consistency(level) {
            ctx.level = Some(level.clone());
        }
    }
    if let Some(offsets) = metadata.get(CONSISTENCY_OFFSETS_GRPC_MD_KEY) {
        ctx.offsets = Some(EncodedOffsets(offsets.clone()));
    }
    if let Some(delay) = metadata.get(CONSISTENCY_MAX_DELAY_GRPC_MD_KEY) {
        if let Ok(parsed) = parse_go_duration(delay) {
            ctx.max_delay = Some(parsed);
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct EncodedOffsets(pub String);

impl EncodedOffsets {
    pub fn lookup(&self, read_compartment: i64, partition_id: i32) -> (PartitionOffsets, bool) {
        if self.0.len() < 3 {
            return (PartitionOffsets::default(), false);
        }
        match &self.0[..3] {
            "v1=" if read_compartment == 0 => match self.lookup_v1(partition_id) {
                Some(offset) => (PartitionOffsets::new_single_cluster(offset), true),
                None => (PartitionOffsets::default(), false),
            },
            "v2=" => self.lookup_v2(read_compartment, partition_id),
            _ => (PartitionOffsets::default(), false),
        }
    }

    fn lookup_v1(&self, partition_id: i32) -> Option<i64> {
        let mut key = format!(",{partition_id}:");
        let mut idx = self.0.find(&key);
        if idx.is_none() {
            key = format!("={partition_id}:");
            idx = self.0.find(&key);
        }
        let start = idx? + key.len();
        let end = self.0[start..]
            .find(',')
            .map_or(self.0.len(), |offset| start + offset);
        self.0[start..end].parse().ok()
    }

    fn lookup_v2(&self, read_compartment: i64, partition_id: i32) -> (PartitionOffsets, bool) {
        if self.0.len() < 3 || &self.0[..3] != "v2=" {
            return (PartitionOffsets::default(), false);
        }
        let key = format!("{read_compartment}/{partition_id}:");
        let comma_key = format!(",{key}");
        let eq_key = format!("={key}");
        let idx = self.0.find(&comma_key).or_else(|| self.0.find(&eq_key));
        let Some(idx) = idx else {
            return (PartitionOffsets::default(), false);
        };
        let start = idx + 1 + key.len();
        let end = self.0[start..]
            .find(',')
            .map_or(self.0.len(), |offset| start + offset);
        let mut offsets = Vec::new();
        for part in self.0[start..end].split(';') {
            match part.parse::<i64>() {
                Ok(offset) => offsets.push(offset),
                Err(_) => return (PartitionOffsets::default(), false),
            }
        }
        (PartitionOffsets::new_multi_cluster(offsets), true)
    }
}

pub fn encode_offsets_v1(offsets: &BTreeMap<i32, i64>) -> EncodedOffsets {
    if offsets.is_empty() {
        return EncodedOffsets::default();
    }
    let mut out = String::from("v1=");
    for (idx, (partition, offset)) in offsets.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&format!("{partition}:{offset}"));
    }
    EncodedOffsets(out)
}

pub fn encode_offsets_v2(
    offsets: &BTreeMap<i64, BTreeMap<i32, PartitionOffsets>>,
) -> EncodedOffsets {
    let count: usize = offsets.values().map(BTreeMap::len).sum();
    if count == 0 {
        return EncodedOffsets::default();
    }
    let mut out = String::from("v2=");
    let mut first = true;
    for (compartment, partitions) in offsets {
        for (partition, cluster_offsets) in partitions {
            if !first {
                out.push(',');
            }
            first = false;
            out.push_str(&format!("{compartment}/{partition}:"));
            for cluster in 0..cluster_offsets.num_kafka_clusters() {
                if cluster > 0 {
                    out.push(';');
                }
                out.push_str(&cluster_offsets.for_kafka_cluster(cluster).to_string());
            }
        }
    }
    EncodedOffsets(out)
}

pub fn encode_offsets_v2_from_slices(entries: &[(i64, i32, Vec<i64>)]) -> EncodedOffsets {
    let mut offsets: BTreeMap<i64, BTreeMap<i32, PartitionOffsets>> = BTreeMap::new();
    for (compartment, partition, values) in entries {
        offsets.entry(*compartment).or_default().insert(
            *partition,
            PartitionOffsets::new_multi_cluster(values.clone()),
        );
    }
    encode_offsets_v2(&offsets)
}

pub fn parse_go_duration(value: &str) -> Result<std::time::Duration, String> {
    let trimmed = value.strip_prefix('+').unwrap_or(value);
    if trimmed.is_empty() {
        return Err("time: invalid duration".into());
    }
    if trimmed == "0" {
        return Ok(std::time::Duration::ZERO);
    }
    let mut total_nanos: u128 = 0;
    let bytes = trimmed.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() {
        let start = idx;
        while idx < bytes.len() && (bytes[idx].is_ascii_digit() || bytes[idx] == b'.') {
            idx += 1;
        }
        if start == idx {
            return Err(format!("time: invalid duration {value:?}"));
        }
        let number: f64 = trimmed[start..idx]
            .parse()
            .map_err(|_| format!("time: invalid duration {value:?}"))?;
        let unit_start = idx;
        while idx < bytes.len() && !bytes[idx].is_ascii_digit() && bytes[idx] != b'.' {
            idx += 1;
        }
        let multiplier = match &trimmed[unit_start..idx] {
            "ns" => 1.0,
            "us" | "µs" | "μs" => 1_000.0,
            "ms" => 1_000_000.0,
            "s" => 1_000_000_000.0,
            "m" => 60.0 * 1_000_000_000.0,
            "h" => 3_600.0 * 1_000_000_000.0,
            _ => return Err(format!("time: invalid duration {value:?}")),
        };
        total_nanos += (number * multiplier) as u128;
    }
    Ok(std::time::Duration::from_nanos(
        total_nanos.min(u64::MAX as u128) as u64,
    ))
}

fn format_frac_trimmed(whole: u128, rem: u128, width: usize) -> String {
    if rem == 0 {
        return whole.to_string();
    }
    let frac = format!("{rem:0width$}");
    let trimmed = frac.trim_end_matches('0');
    format!("{whole}.{trimmed}")
}

/// Formats a `Duration` matching Go's `time.Duration.String()`.
pub fn format_go_duration(duration: std::time::Duration) -> String {
    let nanos = duration.as_nanos();
    if nanos == 0 {
        return "0s".into();
    }
    if nanos < 1_000_000_000 {
        if nanos < 1_000 {
            return format!("{nanos}ns");
        }
        if nanos < 1_000_000 {
            return format!("{}µs", format_frac_trimmed(nanos / 1_000, nanos % 1_000, 3));
        }
        return format!(
            "{}ms",
            format_frac_trimmed(nanos / 1_000_000, nanos % 1_000_000, 6)
        );
    }
    let total_secs = nanos / 1_000_000_000;
    let rem_nanos = nanos % 1_000_000_000;
    let hours = total_secs / 3600;
    let minutes = (total_secs % 3600) / 60;
    let secs = total_secs % 60;
    let mut out = String::new();
    if hours > 0 {
        out.push_str(&format!("{hours}h{minutes}m"));
    } else if minutes > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    out.push_str(&format_frac_trimmed(secs, rem_nanos, 9));
    out.push('s');
    out
}
