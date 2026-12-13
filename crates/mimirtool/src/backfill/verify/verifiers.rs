//! Ported from github.com/grafana/mimir/pkg/mimirtool/backfill/verify.

use crate::backfill::verify::types::BlockMeta;

pub trait BlockVerifier: Send + Sync {
    fn name(&self) -> String;
    fn verify(&self, block_dir: &str, meta: &BlockMeta) -> Result<(), String>;
}

pub struct MetaCheckVerifier;

impl MetaCheckVerifier {
    pub fn new() -> Self {
        Self
    }
}

impl Default for MetaCheckVerifier {
    fn default() -> Self {
        Self::new()
    }
}

impl BlockVerifier for MetaCheckVerifier {
    fn name(&self) -> String {
        "meta-check".to_string()
    }

    fn verify(&self, _block_dir: &str, meta: &BlockMeta) -> Result<(), String> {
        check_meta(meta)
    }
}

pub fn check_meta(meta: &BlockMeta) -> Result<(), String> {
    if meta.thanos.downsample.resolution > 0 {
        return Err("block contains downsampled data".to_string());
    }
    for (label, value) in &meta.thanos.labels {
        match label.as_str() {
            crate::backfill::verify::types::COMPACTOR_SHARD_ID_EXTERNAL_LABEL => {
                if !value.is_empty()
                    && crate::backfill::verify::shard::parse_shard_id_label_value(value).is_none()
                {
                    return Err(format!("invalid {label} external label: {value:?}"));
                }
            }
            crate::backfill::verify::types::THANOS_TENANT_ID_EXTERNAL_LABEL
            | crate::backfill::verify::types::DEPRECATED_INGESTER_ID_EXTERNAL_LABEL
            | crate::backfill::verify::types::DEPRECATED_SHARD_ID_EXTERNAL_LABEL => {}
            _ => return Err(format!("unsupported external label: {label}")),
        }
    }
    for file in &meta.thanos.files {
        if file.rel_path == "meta.json" {
            continue;
        }
        if !valid_rel_path(&file.rel_path) {
            return Err(format!("file with invalid path: {}", file.rel_path));
        }
        if file.size_bytes <= 0 {
            return Err(format!("file with invalid size: {}", file.rel_path));
        }
    }
    if meta.version != 1 {
        return Err("version must be 1".to_string());
    }
    if meta.min_time < 0 || meta.max_time < 0 || meta.max_time < meta.min_time {
        return Err(format!(
            "invalid minTime/maxTime: minTime={}, maxTime={}",
            meta.min_time, meta.max_time
        ));
    }
    let now = chrono::Utc::now().timestamp_millis();
    if meta.min_time > now || meta.max_time > now {
        return Err(format!(
            "block time(s) greater than the present: minTime={} ({}), maxTime={} ({})",
            meta.min_time,
            format_time(meta.min_time),
            meta.max_time,
            format_time(meta.max_time)
        ));
    }
    Ok(())
}

fn valid_rel_path(path: &str) -> bool {
    path == "index"
        || path
            .strip_prefix("chunks/")
            .is_some_and(|name| name.len() == 6 && name.chars().all(|ch| ch.is_ascii_digit()))
}

fn format_time(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let nanos = (ms.rem_euclid(1000) * 1_000_000) as u32;
    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, nanos)
        .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default()
}

pub struct SingleUTCDayVerifier;

impl SingleUTCDayVerifier {
    pub fn new() -> Self {
        Self
    }

    pub fn verify(&self, _block_dir: &str, meta: &BlockMeta) -> Result<(), String> {
        if meta.min_time >= meta.max_time {
            return Err(format!(
                "block time range is empty or inverted: MinTime={} MaxTime={}",
                meta.min_time, meta.max_time
            ));
        }
        let start_day = utc_day_of(meta.min_time);
        let end_day = utc_day_of(meta.max_time - 1);
        if start_day != end_day {
            return Err(format!(
                "block [MinTime={}, MaxTime={}) spans multiple UTC days ({}..{}); blocks must cover exactly one calendar UTC day",
                meta.min_time,
                meta.max_time,
                format_day(start_day),
                format_day(end_day)
            ));
        }
        Ok(())
    }
}

impl BlockVerifier for SingleUTCDayVerifier {
    fn name(&self) -> String {
        "single-utc-day".to_string()
    }

    fn verify(&self, block_dir: &str, meta: &BlockMeta) -> Result<(), String> {
        SingleUTCDayVerifier::verify(self, block_dir, meta)
    }
}

pub fn utc_day_of(ms: i64) -> i64 {
    ms.div_euclid(86_400_000) * 86_400_000
}

pub fn format_day(day_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(day_ms)
        .map(|time| time.format("%Y-%m-%d").to_string())
        .unwrap_or_default()
}

pub struct WellFormedVerifier {
    pub check_chunks: bool,
}

impl WellFormedVerifier {
    pub fn new(check_chunks: bool) -> Self {
        Self { check_chunks }
    }

    pub fn verify(&self, block_dir: &str, meta: &BlockMeta) -> Result<(), String> {
        crate::backfill::verify::tsdb_block::check_block_on_disk(
            std::path::Path::new(block_dir),
            meta,
            self.check_chunks,
        )
        .map_err(|err| format!("well-formed check failed: {err}"))
    }
}

impl BlockVerifier for WellFormedVerifier {
    fn name(&self) -> String {
        "well-formed".to_string()
    }

    fn verify(&self, block_dir: &str, meta: &BlockMeta) -> Result<(), String> {
        WellFormedVerifier::verify(self, block_dir, meta)
    }
}

pub struct DuplicateDayVerifier;

impl DuplicateDayVerifier {
    pub fn new() -> Self {
        Self
    }
}

impl Default for DuplicateDayVerifier {
    fn default() -> Self {
        Self::new()
    }
}

pub struct OverlappingBlockVerifier;

impl OverlappingBlockVerifier {
    pub fn new() -> Self {
        Self
    }
}

impl Default for OverlappingBlockVerifier {
    fn default() -> Self {
        Self::new()
    }
}
impl Default for SingleUTCDayVerifier {
    fn default() -> Self {
        Self::new()
    }
}
