//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/blocks/list/list.go.

use std::collections::BTreeMap;

use anyhow::{anyhow, Result};
use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{
    BlockMeta, DeletionMark, NoCompactMark, DELETION_MARK_FILENAME, NO_COMPACT_MARK_FILENAME,
};
use mimir_storage::tsdb_blocks::block::markers::MARKERS_PATHNAME;
use mimir_storage::tsdb_storage::hash_block_id;
use serde::Serialize;
use ulid::Ulid;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

use super::bucket_config::{
    format_duration_ms, format_go_slice, format_rfc3339_ms, parse_time_flag, standard_bucket,
};

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let user = ctx.flag("user");
    let format = if ctx.has("format") {
        ctx.flag("format")
    } else {
        "tabbed"
    };
    if user.is_empty() {
        return Err(anyhow!("no user specified"));
    }
    if !matches!(format, "tabbed" | "json" | "yaml") {
        return Err(anyhow!("an invalid format was specified: {format}"));
    }
    let bucket = standard_bucket(ctx)?;
    let cfg = ListConfig {
        user: user.to_string(),
        format: format.to_string(),
        show_deleted: ctx.bool("show-deleted"),
        show_labels: ctx.bool("show-labels"),
        show_ulid_time: ctx.bool("show-ulid-time"),
        show_sources: ctx.bool("show-sources"),
        show_parents: ctx.bool("show-parents"),
        show_hints: ctx.bool("show-hints"),
        show_compaction_level: ctx.bool("show-compaction-level"),
        show_block_size: ctx.bool("show-block-size"),
        show_stats: ctx.bool("show-stats"),
        split_count: ctx.int("split-count"),
        min_time: parse_time_flag(ctx.flag("min-time")),
        max_time: parse_time_flag(ctx.flag("max-time")),
        use_ulid_time_for_min_time_check: ctx.bool("use-ulid-time-for-min-time-check"),
    };
    block_on(run_list(&bucket, cfg))
}

pub(crate) struct ListConfig {
    pub user: String,
    pub format: String,
    pub show_deleted: bool,
    pub show_labels: bool,
    pub show_ulid_time: bool,
    pub show_sources: bool,
    pub show_parents: bool,
    pub show_hints: bool,
    pub show_compaction_level: bool,
    pub show_block_size: bool,
    pub show_stats: bool,
    pub split_count: i64,
    pub min_time: Option<i64>,
    pub max_time: Option<i64>,
    pub use_ulid_time_for_min_time_check: bool,
}

async fn run_list(bucket: &BucketClient, cfg: ListConfig) -> Result<()> {
    let load_min = if cfg.use_ulid_time_for_min_time_check {
        cfg.min_time
    } else {
        None
    };
    let (metas, deletion_marks, no_compact_marks) =
        load_meta_files_and_markers(bucket, &cfg.user, cfg.show_deleted, load_min)
            .await
            .map_err(|err| anyhow!("failed to read block metadata: {err}"))?;
    let blocks = build_blocks_list(&metas, &deletion_marks, &no_compact_marks, &cfg);
    if cfg.format == "tabbed" {
        print_tabbed_output(&blocks, &cfg);
        return Ok(());
    }
    let out = if cfg.format == "yaml" {
        let yaml = serde_yaml::to_string(&blocks)?;
        // go.yaml.in/yaml/v3 quotes strings that look like timestamps and
        // fmt.Println appends a newline after the marshaled document.
        let quoted = quote_yaml_timestamps(yaml.trim_end_matches('\n'));
        // yaml.v3 indents sequence entries by four spaces.
        let indented = quoted
            .lines()
            .map(|line| {
                if let Some(rest) = line.strip_prefix("  - ") {
                    format!("    - {rest}")
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        format!("{indented}\n\n")
    } else {
        let json = serde_json::to_string(&blocks)?;
        format!("{json}\n")
    };
    print!("{out}");
    Ok(())
}

#[derive(Clone, Debug)]
struct BlockEntry {
    block_id: Ulid,
    split_id: Option<u32>,
    ulid_time: Option<String>,
    min_time: String,
    max_time: String,
    duration: String,
    duration_seconds: i64,
    no_compact: Option<NoCompactSummary>,
    deletion_time: Option<String>,
    level: Option<i32>,
    size: Option<String>,
    size_bytes: Option<u64>,
    num_series: Option<u64>,
    num_samples: Option<u64>,
    num_chunks: Option<u64>,
    labels: Option<BTreeMap<String, String>>,
    sources: Option<Vec<Ulid>>,
    parents: Option<Vec<Ulid>>,
    hints: Option<Vec<String>>,
}

#[derive(Clone, Debug)]
struct NoCompactSummary {
    time: String,
    reason: String,
}

impl Serialize for BlockEntry {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // encoding/json and yaml.v3 both sort map keys, so a BTreeMap reproduces
        // the key order of Go's map[string]any output.
        let mut map: BTreeMap<&str, serde_json::Value> = BTreeMap::new();
        map.insert("blockID", self.block_id.to_string().into());
        if let Some(v) = self.split_id {
            map.insert("splitID", v.into());
        }
        if let Some(v) = &self.ulid_time {
            map.insert("ulidTime", v.clone().into());
        }
        map.insert("minTime", self.min_time.clone().into());
        map.insert("maxTime", self.max_time.clone().into());
        map.insert("duration", self.duration.clone().into());
        map.insert("durationSeconds", self.duration_seconds.into());
        if let Some(v) = &self.no_compact {
            let mut summary = BTreeMap::new();
            summary.insert("reason", v.reason.clone());
            summary.insert("time", v.time.clone());
            map.insert("noCompact", serde_json::to_value(summary).unwrap());
        }
        if let Some(v) = &self.deletion_time {
            map.insert("deletionTime", v.clone().into());
        }
        if let Some(v) = self.level {
            map.insert("level", v.into());
        }
        if let Some(v) = &self.size {
            map.insert("size", v.clone().into());
        }
        if let Some(v) = self.size_bytes {
            map.insert("sizeBytes", v.into());
        }
        if let Some(v) = self.num_series {
            map.insert("numSeries", v.into());
        }
        if let Some(v) = self.num_samples {
            map.insert("numSamples", v.into());
        }
        if let Some(v) = self.num_chunks {
            map.insert("numChunks", v.into());
        }
        if let Some(v) = &self.labels {
            map.insert("labels", serde_json::to_value(v).unwrap());
        }
        if let Some(v) = &self.sources {
            map.insert(
                "sources",
                v.iter().map(ToString::to_string).collect::<Vec<_>>().into(),
            );
        }
        if let Some(v) = &self.parents {
            map.insert(
                "parents",
                v.iter().map(ToString::to_string).collect::<Vec<_>>().into(),
            );
        }
        if let Some(v) = &self.hints {
            map.insert("hints", v.clone().into());
        }
        map.serialize(serializer)
    }
}

fn build_blocks_list(
    metas: &BTreeMap<Ulid, BlockMeta>,
    deletion_marks: &BTreeMap<Ulid, DeletionMark>,
    no_compact_marks: &BTreeMap<Ulid, NoCompactMark>,
    cfg: &ListConfig,
) -> Vec<BlockEntry> {
    let mut out = Vec::new();
    for b in &sort_blocks(metas) {
        let deletion = deletion_marks.get(&b.ulid);
        if !cfg.show_deleted && deletion.is_some_and(|m| m.deletion_time != 0) {
            continue;
        }
        if cfg.min_time.is_some_and(|min| b.min_time < min) {
            continue;
        }
        if cfg.max_time.is_some_and(|max| b.max_time > max) {
            continue;
        }
        let duration_ms = b.max_time - b.min_time;
        let mut entry = BlockEntry {
            block_id: b.ulid,
            split_id: (cfg.split_count > 0).then(|| hash_block_id(b.ulid) % cfg.split_count as u32),
            ulid_time: cfg
                .show_ulid_time
                .then(|| format_rfc3339_ms(b.ulid.timestamp_ms() as i64)),
            min_time: format_rfc3339_ms(b.min_time),
            max_time: format_rfc3339_ms(b.max_time),
            duration: format_duration_ms(duration_ms),
            duration_seconds: duration_ms.div_euclid(1000),
            no_compact: no_compact_marks.get(&b.ulid).map(|m| NoCompactSummary {
                time: format_rfc3339_ms(m.no_compact_time.saturating_mul(1000)),
                reason: serde_json::to_value(&m.reason)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default(),
            }),
            deletion_time: cfg.show_deleted.then(|| {
                format_rfc3339_ms(
                    deletion
                        .map(|m| m.deletion_time)
                        .unwrap_or(0)
                        .saturating_mul(1000),
                )
            }),
            level: cfg.show_compaction_level.then_some(b.compaction.level),
            size: None,
            size_bytes: None,
            num_series: None,
            num_samples: None,
            num_chunks: None,
            labels: None,
            sources: None,
            parents: None,
            hints: None,
        };
        if cfg.show_block_size {
            let bytes = block_size_bytes(b);
            entry.size = if b.thanos.files.is_empty() {
                Some(String::new())
            } else {
                Some(humanize_ibytes(bytes))
            };
            entry.size_bytes = Some(bytes);
        }
        if cfg.show_stats {
            entry.num_series = Some(b.stats.num_series);
            entry.num_samples = Some(b.stats.num_samples);
            entry.num_chunks = Some(b.stats.num_chunks);
        }
        if cfg.show_labels {
            entry.labels = Some(b.thanos.labels.clone());
        }
        if cfg.show_sources {
            entry.sources = Some(b.compaction.sources.clone());
        }
        if cfg.show_parents {
            entry.parents = Some(b.compaction.parents.iter().map(|p| p.ulid).collect());
        }
        if cfg.show_hints {
            entry.hints = Some(b.compaction.hints.clone());
        }
        out.push(entry);
    }
    out
}

fn block_size_bytes(meta: &BlockMeta) -> u64 {
    meta.thanos
        .files
        .iter()
        .map(|f| f.size_bytes.max(0) as u64)
        .sum()
}

fn humanize_ibytes(size: u64) -> String {
    const SIZES: [&str; 7] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
    if size < 10 {
        return format!("{size} B");
    }
    let base = 1024f64;
    let e = ((size as f64).ln() / base.ln()).floor();
    let suffix = SIZES[e as usize];
    let val = (size as f64 / base.powf(e) * 10.0 + 0.5).floor() / 10.0;
    if val < 10.0 {
        format!("{val:.1} {suffix}")
    } else {
        format!("{val:.0} {suffix}")
    }
}

fn sort_blocks(metas: &BTreeMap<Ulid, BlockMeta>) -> Vec<BlockMeta> {
    let mut blocks: Vec<BlockMeta> = metas.values().cloned().collect();
    blocks.sort_by(|a, b| {
        a.min_time
            .cmp(&b.min_time)
            .then_with(|| (a.max_time - a.min_time).cmp(&(b.max_time - b.min_time)))
            .then_with(|| {
                let sa = a.thanos.labels.get("__compactor_shard_id__");
                let sb = b.thanos.labels.get("__compactor_shard_id__");
                match (sa, sb) {
                    (Some(x), Some(y)) if !x.is_empty() && !y.is_empty() && x != y => {
                        shard_cmp(x, y)
                    }
                    _ => a.ulid.timestamp_ms().cmp(&b.ulid.timestamp_ms()),
                }
            })
    });
    blocks
}

fn shard_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    let parse = |s: &str| -> Option<(u64, u64)> {
        let parts: Vec<_> = s.split('_').collect();
        if parts.len() != 3 || parts[1] != "of" {
            return None;
        }
        Some((parts[0].parse().ok()?, parts[2].parse().ok()?))
    };
    match (parse(a), parse(b)) {
        (Some((ai, ac)), Some((bi, bc))) => ac.cmp(&bc).then_with(|| ai.cmp(&bi)),
        _ => a.cmp(b),
    }
}

pub(crate) async fn load_meta_files_and_markers(
    bucket: &BucketClient,
    user: &str,
    show_deleted: bool,
    ulid_min_time: Option<i64>,
) -> Result<(
    BTreeMap<Ulid, BlockMeta>,
    BTreeMap<Ulid, DeletionMark>,
    BTreeMap<Ulid, NoCompactMark>,
)> {
    let mut deleted_blocks = BTreeMap::new();
    let mut deletion_marker_files = Vec::new();
    let mut no_compact_marker_files = Vec::new();
    let prefix = format!("{user}/{MARKERS_PATHNAME}");
    for name in bucket.iter_dir(&prefix).await? {
        let base = name.rsplit('/').next().unwrap_or(name.as_str()).to_string();
        let is_deletion = parse_mark_filename(&base, DELETION_MARK_FILENAME);
        let is_no_compact = parse_mark_filename(&base, NO_COMPACT_MARK_FILENAME);
        if let Some(id) = is_deletion {
            deleted_blocks.insert(id, true);
            deletion_marker_files.push(name.clone());
        }
        if is_no_compact.is_some() {
            no_compact_marker_files.push(name);
        }
    }

    let mut meta_paths = Vec::new();
    for name in bucket.iter_dir(user).await? {
        let Some(id) = block_dir_id(&name) else {
            continue;
        };
        if !show_deleted && deleted_blocks.get(&id).copied().unwrap_or(false) {
            continue;
        }
        if let Some(min) = ulid_min_time {
            if (id.timestamp_ms() as i64) < min {
                continue;
            }
        }
        meta_paths.push(format!("{}/meta.json", name.trim_end_matches('/')));
    }

    let mut deletion_details = BTreeMap::new();
    if show_deleted {
        for path in &deletion_marker_files {
            match bucket.download(path).await {
                Ok(bytes) => {
                    if let Ok(mark) = serde_json::from_slice::<DeletionMark>(&bytes) {
                        deletion_details.insert(mark.id, mark);
                    }
                }
                Err(err) if err.is_not_found() => {}
                Err(err) => return Err(err.into()),
            }
        }
    }
    let mut no_compact_details = BTreeMap::new();
    for path in &no_compact_marker_files {
        match bucket.download(path).await {
            Ok(bytes) => {
                if let Ok(mark) = serde_json::from_slice::<NoCompactMark>(&bytes) {
                    no_compact_details.insert(mark.id, mark);
                }
            }
            Err(err) if err.is_not_found() => {}
            Err(err) => return Err(err.into()),
        }
    }
    let mut metas = BTreeMap::new();
    for path in &meta_paths {
        match bucket.download(path).await {
            Ok(bytes) => {
                let meta: BlockMeta =
                    serde_json::from_slice(&bytes).map_err(|err| anyhow!("{err}"))?;
                metas.insert(meta.ulid, meta);
            }
            Err(err) if err.is_not_found() => {}
            Err(err) => return Err(err.into()),
        }
    }
    Ok((metas, deletion_details, no_compact_details))
}

fn parse_mark_filename(name: &str, suffix: &str) -> Option<Ulid> {
    let (id, mark) = name.split_once('-')?;
    if mark != suffix {
        return None;
    }
    Ulid::from_string(id).ok()
}

fn block_dir_id(name: &str) -> Option<Ulid> {
    let base = name.trim_end_matches('/').rsplit('/').next()?;
    Ulid::from_string(base).ok()
}

fn print_tabbed_output(blocks: &[BlockEntry], cfg: &ListConfig) {
    let mut headers = vec!["Block ID".to_string()];
    if cfg.split_count > 0 {
        headers.push("Split ID".to_string());
    }
    if cfg.show_ulid_time {
        headers.push("ULID Time".to_string());
    }
    headers.extend(["Min Time", "Max Time", "Duration", "No Compact"].map(String::from));
    if cfg.show_deleted {
        headers.push("Deletion Time".to_string());
    }
    if cfg.show_compaction_level {
        headers.push("Lvl".to_string());
    }
    if cfg.show_block_size {
        headers.push("Size".to_string());
    }
    if cfg.show_stats {
        headers.extend(["Series", "Samples", "Chunks"].map(String::from));
    }
    if cfg.show_labels {
        headers.push("Labels".to_string());
    }
    if cfg.show_sources {
        headers.push("Sources".to_string());
    }
    if cfg.show_parents {
        headers.push("Parents".to_string());
    }
    if cfg.show_hints {
        headers.push("Hints".to_string());
    }

    let mut rows: Vec<Vec<String>> = vec![headers];
    for b in blocks {
        let mut row = vec![b.block_id.to_string()];
        if cfg.split_count > 0 {
            row.push(b.split_id.unwrap_or(0).to_string());
        }
        if cfg.show_ulid_time {
            row.push(b.ulid_time.clone().unwrap_or_default());
        }
        row.push(b.min_time.clone());
        row.push(b.max_time.clone());
        row.push(b.duration.clone());
        row.push(match &b.no_compact {
            Some(v) => format!("[Time: {} Reason: {}]", v.time, v.reason),
            None => String::new(),
        });
        if cfg.show_deleted {
            row.push(b.deletion_time.clone().unwrap_or_default());
        }
        if cfg.show_compaction_level {
            row.push(b.level.unwrap_or(0).to_string());
        }
        if cfg.show_block_size {
            row.push(b.size.clone().unwrap_or_default());
        }
        if cfg.show_stats {
            row.push(b.num_series.unwrap_or(0).to_string());
            row.push(b.num_samples.unwrap_or(0).to_string());
            row.push(b.num_chunks.unwrap_or(0).to_string());
        }
        if cfg.show_labels {
            row.push(format!(
                "{{{}}}",
                b.labels
                    .as_ref()
                    .map(|labels| labels
                        .iter()
                        .map(|(k, v)| format!(
                            "{k}=\"{}\"",
                            v.replace('\\', "\\\\").replace('"', "\\\"")
                        ))
                        .collect::<Vec<_>>()
                        .join(","))
                    .unwrap_or_default()
            ));
        }
        if cfg.show_sources {
            row.push(format_go_slice(b.sources.as_deref().unwrap_or(&[])));
        }
        if cfg.show_parents {
            row.push(format_go_slice(b.parents.as_deref().unwrap_or(&[])));
        }
        if cfg.show_hints {
            row.push(format_go_slice(b.hints.as_deref().unwrap_or(&[])));
        }
        rows.push(row);
    }
    print!("{}", tabwriter(&rows));
}

/// Go text/tabwriter with minwidth=1, tabwidth=4, padding=3, padchar=' ', flags=0.
fn tabwriter(rows: &[Vec<String>]) -> String {
    let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
    let mut widths = vec![0usize; columns];
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.chars().count());
        }
    }
    let mut out = String::new();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            out.push_str(cell);
            if i + 1 < row.len() {
                let padding = widths[i] + 3 - cell.chars().count();
                out.extend(std::iter::repeat_n(' ', padding));
            } else {
                out.push('\n');
            }
        }
    }
    out
}

fn quote_yaml_timestamps(yaml: &str) -> String {
    let re = regex::Regex::new(
        r"^(\s*(?:-\s+)?[^:]+: )(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z)$",
    )
    .unwrap();
    yaml.lines()
        .map(|line| re.replace(line, "$1\"$2\"").into_owned())
        .collect::<Vec<_>>()
        .join("\n")
}

pub(crate) fn block_on<F: std::future::Future>(future: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => tokio::task::block_in_place(|| handle.block_on(future)),
        Err(_) => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("failed to build runtime")
            .block_on(future),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, min: i64, max: i64) -> BlockEntry {
        BlockEntry {
            block_id: Ulid::from_string(id).unwrap(),
            split_id: None,
            ulid_time: None,
            min_time: format_rfc3339_ms(min),
            max_time: format_rfc3339_ms(max),
            duration: format_duration_ms(max - min),
            duration_seconds: (max - min).div_euclid(1000),
            no_compact: None,
            deletion_time: None,
            level: None,
            size: None,
            size_bytes: None,
            num_series: None,
            num_samples: None,
            num_chunks: None,
            labels: None,
            sources: None,
            parents: None,
            hints: None,
        }
    }

    #[test]
    fn tabbed_output_matches_go_spacing() {
        let blocks = [entry(
            "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            1700000000000,
            1700003600000,
        )];
        let _cfg = ListConfig {
            user: "t".into(),
            format: "tabbed".into(),
            show_deleted: false,
            show_labels: false,
            show_ulid_time: false,
            show_sources: false,
            show_parents: false,
            show_hints: false,
            show_compaction_level: false,
            show_block_size: false,
            show_stats: false,
            split_count: 0,
            min_time: None,
            max_time: None,
            use_ulid_time_for_min_time_check: false,
        };
        let out = tabwriter(&[
            vec![
                "Block ID".into(),
                "Min Time".into(),
                "Max Time".into(),
                "Duration".into(),
                "No Compact".into(),
            ],
            vec![
                blocks[0].block_id.to_string(),
                blocks[0].min_time.clone(),
                blocks[0].max_time.clone(),
                blocks[0].duration.clone(),
                String::new(),
            ],
        ]);
        assert_eq!(
            out,
            "Block ID                     Min Time               Max Time               Duration   No Compact\n\
             01ARZ3NDEKTSV4RRFFQ69G5FAV   2023-11-14T22:13:20Z   2023-11-14T23:13:20Z   1h0m0s     \n"
        );
    }

    #[test]
    fn json_orders_keys_like_go() {
        let blocks = [entry(
            "01ARZ3NDEKTSV4RRFFQ69G5FAV",
            1700000000000,
            1700003600000,
        )];
        let json = serde_json::to_string(&blocks).unwrap();
        assert_eq!(
            json,
            r#"[{"blockID":"01ARZ3NDEKTSV4RRFFQ69G5FAV","duration":"1h0m0s","durationSeconds":3600,"maxTime":"2023-11-14T23:13:20Z","minTime":"2023-11-14T22:13:20Z"}]"#
        );
    }
}
