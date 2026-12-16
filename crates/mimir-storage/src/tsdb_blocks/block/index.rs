//! Prometheus TSDB block index health checks, verification and rewrite support.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/block/index.go

use std::fs;
use std::io::{Read, Write};
use std::path::Path;

use mimir_tsdb::chunkenc::{EncodedChunk, Encoding};
use mimir_tsdb::chunks_block::{BlockChunksWriter, DEFAULT_CHUNK_SEGMENT_SIZE};
use mimir_tsdb::index::{IndexReader, IndexWriter};
use mimir_tsdb::labels::Labels;
use thiserror::Error;
use ulid::Ulid;

use crate::shipper::{BlockMeta, BlockStats};

pub const MAGIC_INDEX: u32 = 0xBAAA_D700;
pub const INDEX_FORMAT_V1: u8 = 1;
pub const INDEX_FORMAT_V2: u8 = 2;
pub const INDEX_FORMAT_V3: u8 = 3;
pub const INDEX_FILENAME: &str = "index";
pub const CHUNKS_DIRNAME: &str = "chunks";
pub const SERIES_BYTE_ALIGN: usize = 16;
pub const INDEX_TOC_LEN: usize = 6 * 8 + 4;

#[derive(Debug, Error)]
pub enum BlockIndexError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Index(#[from] mimir_tsdb::index::IndexError),
    #[error("invalid index magic number {0:#x}")]
    InvalidMagic(u32),
    #[error("unknown index file version {0}")]
    UnknownVersion(u8),
    #[error("index file too small to contain a valid TOC (size: {size}, minimum: {min})")]
    TocTooSmall { size: usize, min: usize },
    #[error("read index TOC: {0}")]
    Toc(String),
    #[error("invalid TOC: {0}")]
    InvalidToc(String),
    #[error("read symbols: {0}")]
    Symbols(String),
    #[error("unknown symbol offset {0}")]
    UnknownSymbol(u32),
    #[error("invalid series: {0}")]
    Series(String),
    #[error("index checksum mismatch (expected {expected:#x}, actual {actual:#x})")]
    Checksum { expected: u32, actual: u32 },
    #[error("open index file: {0}")]
    OpenIndex(String),
    #[error("get all postings: {0}")]
    Postings(String),
    #[error("empty label set detected for series {0}")]
    EmptyLabels(u64),
    #[error("series {current} out of order; previous {previous}")]
    OutOfOrderSeries { current: String, previous: String },
    #[error("empty chunks for series {0}")]
    EmptyChunks(u64),
    #[error("walk postings: {0}")]
    WalkPostings(String),
    #[error("chunk error: {0}")]
    Chunk(String),
    #[error("meta error: {0}")]
    Meta(#[from] crate::shipper::ShipperError),
}

/// Ported from block.HealthStats.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HealthStats {
    pub index_format: u8,
    pub symbol_table_size: u64,
    pub total_series: i64,
    pub out_of_order_series: i64,
    pub out_of_order_chunks: i64,
    pub duplicated_chunks: i64,
    pub outside_chunks: i64,
    pub complete_outside_chunks: i64,
    pub issue_347_outside_chunks: i64,
    pub out_of_order_labels: i64,
}

impl HealthStats {
    pub fn unsupported_index_format(&self) -> Result<(), BlockIndexError> {
        if self.index_format != INDEX_FORMAT_V2 {
            return Err(BlockIndexError::Toc(format!(
                "index uses format {} which is not supported ([2] are supported)",
                self.index_format
            )));
        }
        Ok(())
    }

    pub fn out_of_order_labels_err(&self) -> Option<String> {
        (self.out_of_order_labels > 0).then(|| {
            format!(
                "index contains {} postings with out of order labels",
                self.out_of_order_labels
            )
        })
    }

    pub fn issue_347_outside_chunks_err(&self) -> Option<String> {
        (self.issue_347_outside_chunks > 0).then(|| {
            format!(
                "found {} chunks outside the block time range introduced by https://github.com/prometheus/tsdb/issues/347",
                self.issue_347_outside_chunks
            )
        })
    }

    pub fn out_of_order_chunks_err(&self) -> Option<String> {
        if self.out_of_order_chunks <= 0 {
            return None;
        }
        Some(format!(
            "{}/{} series have an average of {:.3} out-of-order chunks: {:.3} of these are exact duplicates (in terms of data and time range)",
            self.out_of_order_series,
            self.total_series,
            self.out_of_order_chunks as f64 / self.out_of_order_series as f64,
            self.duplicated_chunks as f64 / self.out_of_order_chunks as f64,
        ))
    }

    pub fn critical_err(&self) -> Option<String> {
        let mut msgs = Vec::new();
        let partial =
            self.outside_chunks - (self.complete_outside_chunks + self.issue_347_outside_chunks);
        if partial > 0 {
            msgs.push(format!(
                "found {partial} chunks partially outside the block time range"
            ));
        }
        if self.complete_outside_chunks > 0 {
            msgs.push(format!(
                "found {} chunks completely outside the block time range",
                self.complete_outside_chunks
            ));
        }
        (!msgs.is_empty()).then(|| msgs.join(", "))
    }

    pub fn any_err(&self) -> Option<String> {
        let mut msgs = Vec::new();
        if let Some(e) = self.critical_err() {
            msgs.push(e);
        }
        if let Err(e) = self.unsupported_index_format() {
            msgs.push(e.to_string());
        }
        if let Some(e) = self.issue_347_outside_chunks_err() {
            msgs.push(e);
        }
        if let Some(e) = self.out_of_order_labels_err() {
            msgs.push(e);
        }
        if let Some(e) = self.out_of_order_chunks_err() {
            msgs.push(e);
        }
        (!msgs.is_empty()).then(|| msgs.join(", "))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkEncoding {
    Xor,
    Histogram,
    FloatHistogram,
    Xor2,
    HistogramSt,
    FloatHistogramSt,
}

impl ChunkEncoding {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::Xor => 1,
            Self::Histogram => 2,
            Self::FloatHistogram => 3,
            Self::Xor2 => 4,
            Self::HistogramSt => 5,
            Self::FloatHistogramSt => 6,
        }
    }

    pub fn from_u8(value: u8) -> Result<Self, BlockIndexError> {
        match value {
            1 => Ok(Self::Xor),
            2 => Ok(Self::Histogram),
            3 => Ok(Self::FloatHistogram),
            4 => Ok(Self::Xor2),
            5 => Ok(Self::HistogramSt),
            6 => Ok(Self::FloatHistogramSt),
            other => Err(BlockIndexError::Chunk(format!(
                "unsupported chunk encoding {other}"
            ))),
        }
    }

    pub fn is_histogram(self) -> bool {
        matches!(
            self,
            Self::Histogram | Self::FloatHistogram | Self::HistogramSt | Self::FloatHistogramSt
        )
    }
}

/// In-memory chunk used by rewrite and stats tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkData {
    pub encoding: ChunkEncoding,
    pub num_samples: u64,
    pub data: Vec<u8>,
}

impl ChunkData {
    pub fn from_encoded(encoding: ChunkEncoding, data: Vec<u8>) -> Result<Self, BlockIndexError> {
        let encoding_id = Encoding::from_u8(encoding.as_u8())
            .map_err(|err| BlockIndexError::Chunk(err.to_string()))?;
        let chunk = EncodedChunk::from_bytes(encoding_id, data)
            .map_err(|err| BlockIndexError::Chunk(err.to_string()))?;
        Ok(Self {
            encoding,
            num_samples: chunk.num_samples() as u64,
            data: chunk.into_bytes(),
        })
    }

    /// Builds a real chunk of `num_samples` samples evenly spaced over
    /// `[min_time, max_time]`, decodable by deep block verification.
    pub fn for_test_with_range(
        encoding: ChunkEncoding,
        num_samples: u64,
        min_time: i64,
        max_time: i64,
    ) -> Self {
        use mimir_tsdb::chunkenc::{
            FloatHistogramChunk, FloatHistogramStChunk, Histogram, HistogramChunk,
            HistogramStChunk, Xor2Chunk, XorChunk,
        };
        assert!(num_samples > 0 && max_time >= min_time);
        let step = if num_samples > 1 {
            (max_time - min_time) / (num_samples as i64 - 1)
        } else {
            0
        };
        let ts = |i: u64| {
            if i + 1 == num_samples {
                max_time
            } else {
                min_time + i as i64 * step
            }
        };
        let h = |i: u64| Histogram {
            count: i + 1,
            zero_count: i + 1,
            sum: i as f64,
            ..Default::default()
        };
        let data = match encoding {
            ChunkEncoding::Xor => {
                let mut c = XorChunk::new();
                let mut app = c.appender().unwrap();
                for i in 0..num_samples {
                    app.append(0, ts(i), i as f64).unwrap();
                }
                c.into_bytes()
            }
            ChunkEncoding::Xor2 => {
                let mut c = Xor2Chunk::new();
                let mut app = c.appender().unwrap();
                for i in 0..num_samples {
                    app.append(0, ts(i), i as f64).unwrap();
                }
                c.into_bytes()
            }
            ChunkEncoding::Histogram => {
                let mut c = HistogramChunk::new();
                let mut app = c.appender().unwrap();
                for i in 0..num_samples {
                    app.append_histogram(None, 0, ts(i), &h(i), false).unwrap();
                }
                c.into_bytes()
            }
            ChunkEncoding::HistogramSt => {
                let mut c = HistogramStChunk::new();
                let mut app = c.appender().unwrap();
                for i in 0..num_samples {
                    app.append_histogram(None, 0, ts(i), &h(i), false).unwrap();
                }
                c.into_bytes()
            }
            ChunkEncoding::FloatHistogram => {
                let mut c = FloatHistogramChunk::new();
                let mut app = c.appender().unwrap();
                for i in 0..num_samples {
                    app.append_float_histogram(None, 0, ts(i), &h(i).to_float(), false)
                        .unwrap();
                }
                c.into_bytes()
            }
            ChunkEncoding::FloatHistogramSt => {
                let mut c = FloatHistogramStChunk::new();
                let mut app = c.appender().unwrap();
                for i in 0..num_samples {
                    app.append_float_histogram(None, 0, ts(i), &h(i).to_float(), false)
                        .unwrap();
                }
                c.into_bytes()
            }
        };
        Self::from_encoded(encoding, data).unwrap()
    }

    /// Builds a minimal chunk payload whose first two bytes hold the sample count. This is
    /// sufficient for index/stat tests; actual sample payloads are only copied by rewrite.
    pub fn for_test(encoding: ChunkEncoding, num_samples: u64) -> Self {
        let mut data = vec![0u8; 8];
        data[..2].copy_from_slice(&(num_samples as u16).to_be_bytes());
        data[2] = encoding.as_u8();
        Self {
            encoding,
            num_samples,
            data,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkMeta {
    pub ref_id: u64,
    pub min_time: i64,
    pub max_time: i64,
    pub chunk: ChunkData,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesEntry {
    pub labels: Vec<(String, String)>,
    pub chunks: Vec<ChunkMeta>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Toc {
    symbols: u64,
    series: u64,
}

fn be32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn be64(bytes: &[u8]) -> u64 {
    u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

fn read_toc(bytes: &[u8]) -> Result<Toc, BlockIndexError> {
    if bytes.len() < INDEX_TOC_LEN {
        return Err(BlockIndexError::TocTooSmall {
            size: bytes.len(),
            min: INDEX_TOC_LEN,
        });
    }
    let start = bytes.len() - INDEX_TOC_LEN;
    let payload = &bytes[start..start + 48];
    let expected = be32(&bytes[start + 48..start + 52]);
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(BlockIndexError::Checksum { expected, actual });
    }
    Ok(Toc {
        symbols: be64(&payload[0..8]),
        series: be64(&payload[8..16]),
    })
}

fn read_uvarint(bytes: &[u8], pos: &mut usize) -> Result<u64, BlockIndexError> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *bytes
            .get(*pos)
            .ok_or_else(|| BlockIndexError::Series("unexpected end of varint".to_string()))?;
        *pos += 1;
        if shift == 63 && byte > 1 {
            return Err(BlockIndexError::Series("varint overflow".to_string()));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
        shift += 7;
        if shift >= 64 {
            return Err(BlockIndexError::Series("varint overflow".to_string()));
        }
    }
}

/// Ported from block.readIndexSymbolTableSize.
pub fn read_index_symbol_table_size(path: impl AsRef<Path>) -> Result<u64, BlockIndexError> {
    let bytes = fs::read(path)?;
    let toc = read_toc(&bytes)?;
    if toc.series <= toc.symbols {
        return Err(BlockIndexError::InvalidToc(format!(
            "series offset ({}) before symbols offset ({})",
            toc.series, toc.symbols
        )));
    }
    Ok(toc.series - toc.symbols)
}

/// Ported from block.GatherBlockHealthStats.
pub fn gather_block_health_stats(
    block_dir: impl AsRef<Path>,
    min_time: i64,
    max_time: i64,
    check_chunks: bool,
) -> Result<HealthStats, BlockIndexError> {
    let block_dir = block_dir.as_ref();
    let index_path = block_dir.join(INDEX_FILENAME);
    let bytes = fs::read(&index_path).map_err(|e| BlockIndexError::OpenIndex(e.to_string()))?;
    let toc = read_toc(&bytes)?;
    let version = *bytes
        .get(4)
        .ok_or_else(|| BlockIndexError::OpenIndex("missing version".to_string()))?;
    let mut stats = HealthStats {
        index_format: version,
        ..Default::default()
    };
    stats.symbol_table_size = {
        if toc.series <= toc.symbols {
            return Err(BlockIndexError::InvalidToc(format!(
                "series offset ({}) before symbols offset ({})",
                toc.series, toc.symbols
            )));
        }
        toc.series - toc.symbols
    };
    let reader = IndexReader::from_bytes(bytes)?;
    let postings = reader.postings("", &[""])?;
    let chunks_data = if check_chunks {
        Some(read_chunks_dir(&block_dir.join(CHUNKS_DIRNAME))?)
    } else {
        None
    };

    let mut last_labels = Labels::default();
    for id in postings {
        let (labels, chunks) = reader.series(id)?;
        stats.total_series += 1;
        if labels.is_empty() {
            return Err(BlockIndexError::EmptyLabels(id));
        }
        if !last_labels.is_empty() && labels <= last_labels {
            return Err(BlockIndexError::OutOfOrderSeries {
                current: format!("{labels:?}"),
                previous: format!("{last_labels:?}"),
            });
        }
        let mut last_name = "";
        for (idx, (name, _)) in labels.iter().enumerate() {
            if idx > 0 && name < last_name {
                stats.out_of_order_labels += 1;
            }
            last_name = name;
        }
        if chunks.is_empty() {
            return Err(BlockIndexError::EmptyChunks(id));
        }

        if let Some(all_chunks) = &chunks_data {
            for (i, chunk) in chunks.iter().enumerate() {
                let raw = all_chunks
                    .iter()
                    .find(|c| c.ref_id == chunk.ref_id)
                    .ok_or_else(|| {
                        BlockIndexError::Chunk(format!(
                            "verify chunk {i} of series {id}: failed to read chunk {}",
                            chunk.ref_id
                        ))
                    })?;
                verify_chunk(raw, chunk.min_time, chunk.max_time).map_err(|err| {
                    BlockIndexError::Chunk(format!("verify chunk {i} of series {id}: {err}"))
                })?;
            }
        }

        let mut out_of_order = 0i64;
        for i in 0..chunks.len() {
            let c = &chunks[i];
            if c.min_time < min_time || c.max_time > max_time {
                stats.outside_chunks += 1;
                if c.min_time > max_time || c.max_time < min_time {
                    stats.complete_outside_chunks += 1;
                } else if c.min_time == max_time {
                    stats.issue_347_outside_chunks += 1;
                }
            }
            if i == 0 {
                continue;
            }
            let prev = &chunks[i - 1];
            if c.min_time > prev.max_time {
                continue;
            }
            if c.min_time == prev.min_time && c.max_time == prev.max_time {
                stats.duplicated_chunks += 1;
                continue;
            }
            out_of_order += 1;
        }
        if out_of_order > 0 {
            stats.out_of_order_series += 1;
            stats.out_of_order_chunks += out_of_order;
        }
        last_labels = labels;
    }
    Ok(stats)
}

fn read_chunks_dir(dir: &Path) -> Result<Vec<ChunkMeta>, BlockIndexError> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Ok(seq) = name.parse::<u32>() {
            files.push((seq, entry.path()));
        }
    }
    files.sort_by_key(|(seq, _)| *seq);
    let mut result = Vec::new();
    for (idx, (_, path)) in files.into_iter().enumerate() {
        let bytes = fs::read(path)?;
        if bytes.len() < 8 {
            return Err(BlockIndexError::Chunk(
                "segment header too short".to_string(),
            ));
        }
        if be32(&bytes[..4]) != 0x85BD_40DD {
            return Err(BlockIndexError::Chunk(
                "invalid chunk segment magic".to_string(),
            ));
        }
        let mut pos = 8usize;
        while pos < bytes.len() {
            let mut vp = pos;
            let data_len = read_uvarint(&bytes, &mut vp)? as usize;
            if vp >= bytes.len() {
                return Err(BlockIndexError::Chunk("missing chunk encoding".into()));
            }
            let encoding = ChunkEncoding::from_u8(bytes[vp])?;
            let data_start = vp + 1;
            let data_end = data_start
                .checked_add(data_len)
                .ok_or_else(|| BlockIndexError::Chunk("chunk length overflow".into()))?;
            let crc_end = data_end
                .checked_add(4)
                .ok_or_else(|| BlockIndexError::Chunk("chunk checksum overflow".into()))?;
            if crc_end > bytes.len() {
                return Err(BlockIndexError::Chunk("chunk past segment end".to_string()));
            }
            let expected = be32(&bytes[data_end..crc_end]);
            let actual = crc32c::crc32c(&bytes[vp..data_end]);
            if expected != actual {
                return Err(BlockIndexError::Checksum { expected, actual });
            }
            let chunk = ChunkData::from_encoded(encoding, bytes[data_start..data_end].to_vec())?;
            result.push(ChunkMeta {
                ref_id: ((idx as u64) << 32) | pos as u64,
                min_time: 0,
                max_time: 0,
                chunk,
            });
            pos = crc_end;
        }
    }
    Ok(result)
}

fn format_timestamp(ts: i64) -> String {
    let t = if ts >= 0 {
        std::time::UNIX_EPOCH + std::time::Duration::from_millis(ts as u64)
    } else {
        std::time::UNIX_EPOCH - std::time::Duration::from_millis(ts.unsigned_abs())
    };
    format!(
        "{ts} ({})",
        mimir_common::logging::format_rfc3339_nano_utc(t)
    )
}

fn for_each_sample_timestamp(
    chunk: &EncodedChunk,
    chunk_ref: u64,
    mut f: impl FnMut(i64) -> Result<(), String>,
) -> Result<(), String> {
    macro_rules! drain {
        ($it:expr, $map:expr) => {{
            let mut it = $it;
            loop {
                match it.next_sample() {
                    Ok(Some(s)) => f($map(s))?,
                    Ok(None) => break,
                    Err(err) => {
                        return Err(format!(
                            "failed to iterate over chunk samples, chunk {chunk_ref}: {err}"
                        ))
                    }
                }
            }
        }};
    }
    match chunk {
        EncodedChunk::Xor(c) => drain!(c.iter(), |(t, _): (i64, f64)| t),
        EncodedChunk::Xor2(c) => drain!(c.iter(), |(t, _): (i64, f64)| t),
        EncodedChunk::Histogram(c) => drain!(c.iter(), |t: i64| t),
        EncodedChunk::HistogramSt(c) => drain!(c.iter(), |t: i64| t),
        EncodedChunk::FloatHistogram(c) => drain!(c.iter(), |t: i64| t),
        EncodedChunk::FloatHistogramSt(c) => drain!(c.iter(), |t: i64| t),
    }
    Ok(())
}

/// Ported from block.verifyChunks: decodes every sample and checks timestamps against the
/// indexed chunk bounds.
fn verify_chunk(chunk: &ChunkMeta, min_time: i64, max_time: i64) -> Result<(), String> {
    let r = chunk.ref_id;
    if chunk.chunk.data.is_empty() {
        return Err(format!("empty chunk {r}"));
    }
    let encoding = Encoding::from_u8(chunk.chunk.encoding.as_u8())
        .map_err(|err| format!("failed to read chunk {r}: {err}"))?;
    let decoded = EncodedChunk::from_bytes(encoding, chunk.chunk.data.clone())
        .map_err(|err| format!("failed to read chunk {r}: {err}"))?;

    let mut samples = 0u64;
    let mut prev_ts = -1i64;
    for_each_sample_timestamp(&decoded, r, |ts| {
        if samples == 0 {
            if ts != min_time {
                return Err(format!(
                    "first sample doesn't match chunk MinTime, chunk: {r}, chunk MinTime: {}, sample timestamp: {}",
                    format_timestamp(min_time),
                    format_timestamp(ts)
                ));
            }
        } else if ts <= prev_ts {
            return Err(format!(
                "out of order sample timestamps, chunk {r}, previous timestamp: {}, sample timestamp: {}",
                format_timestamp(prev_ts),
                format_timestamp(ts)
            ));
        }
        samples += 1;
        prev_ts = ts;
        Ok(())
    })?;

    if samples == 0 {
        return Err(format!("no samples found in chunk {r}"));
    }
    if prev_ts != max_time {
        return Err(format!(
            "last sample doesn't match chunk MaxTime, chunk: {r}, chunk MaxTime: {}, sample timestamp: {}",
            format_timestamp(max_time),
            format_timestamp(prev_ts)
        ));
    }
    Ok(())
}

/// Ported from block.VerifyBlock.
pub fn verify_block(
    block_dir: impl AsRef<Path>,
    min_time: i64,
    max_time: i64,
    check_chunks: bool,
) -> Result<(), BlockIndexError> {
    let stats = gather_block_health_stats(block_dir, min_time, max_time, check_chunks)?;
    match stats.any_err() {
        Some(err) => Err(BlockIndexError::Toc(err)),
        None => Ok(()),
    }
}

/// Ported from block.updateStats.
pub fn update_stats(stats: &mut BlockStats, series: u64, chunks: &[ChunkMeta]) {
    stats.num_series += series;
    stats.num_chunks += chunks.len() as u64;
    for chunk in chunks {
        stats.num_samples += chunk.chunk.num_samples;
        if chunk.chunk.encoding.is_histogram() {
            stats.num_histogram_samples += chunk.chunk.num_samples;
        } else {
            stats.num_float_samples += chunk.chunk.num_samples;
        }
    }
}

/// Writes a complete Prometheus TSDB block from in-memory series. Used by rewrite and tests.
pub fn write_block(
    dir: impl AsRef<Path>,
    meta: &BlockMeta,
    series: &mut [SeriesEntry],
) -> Result<(), BlockIndexError> {
    let mut symbols: Vec<String> = Vec::new();
    for entry in series.iter() {
        for (name, value) in &entry.labels {
            symbols.push(name.clone());
            symbols.push(value.clone());
        }
    }
    symbols.sort();
    symbols.dedup();
    write_block_with_symbols(
        dir.as_ref(),
        meta,
        series,
        &symbols,
        DEFAULT_CHUNK_SEGMENT_SIZE,
    )
}

/// Like [write_block], but rotates chunk segment files at `segment_size` bytes
/// (Go `chunks.NewWriterWithSegSize`).
pub fn write_block_with_chunk_segment_size(
    dir: impl AsRef<Path>,
    meta: &BlockMeta,
    series: &mut [SeriesEntry],
    segment_size: usize,
) -> Result<(), BlockIndexError> {
    let mut symbols: Vec<String> = Vec::new();
    for entry in series.iter() {
        for (name, value) in &entry.labels {
            symbols.push(name.clone());
            symbols.push(value.clone());
        }
    }
    symbols.sort();
    symbols.dedup();
    write_block_with_symbols(dir.as_ref(), meta, series, &symbols, segment_size)
}

fn write_block_with_symbols(
    dir: &Path,
    meta: &BlockMeta,
    series: &mut [SeriesEntry],
    symbols: &[String],
    segment_size: usize,
) -> Result<(), BlockIndexError> {
    fs::create_dir_all(dir.join(CHUNKS_DIRNAME))?;
    for entry in series.iter() {
        let mut prev = None;
        for chunk in &entry.chunks {
            if chunk.max_time < chunk.min_time {
                return Err(BlockIndexError::Series(
                    "invalid chunk time range".to_string(),
                ));
            }
            if let Some(prev) = prev {
                if chunk.min_time <= prev {
                    return Err(BlockIndexError::Series("chunks overlap".to_string()));
                }
            }
            prev = Some(chunk.max_time);
        }
    }
    series.sort_by(|a, b| a.labels.cmp(&b.labels));

    let chunk_err = |err: mimir_tsdb::chunks_block::BlockChunksError| {
        BlockIndexError::Chunk(format!("write chunks: {err}"))
    };
    let mut chunk_writer =
        BlockChunksWriter::with_segment_size(dir.join(CHUNKS_DIRNAME), segment_size)
            .map_err(chunk_err)?;
    for entry in series.iter_mut() {
        let mut metas = Vec::with_capacity(entry.chunks.len());
        for chunk in &entry.chunks {
            let encoding = Encoding::from_u8(chunk.chunk.encoding.as_u8())
                .map_err(|err| BlockIndexError::Chunk(err.to_string()))?;
            let encoded = EncodedChunk::from_bytes(encoding, chunk.chunk.data.clone())
                .map_err(|err| BlockIndexError::Chunk(err.to_string()))?;
            metas.push(mimir_tsdb::chunks_block::ChunkMeta {
                ref_id: 0,
                min_time: chunk.min_time,
                max_time: chunk.max_time,
                chunk: Some(encoded),
            });
        }
        chunk_writer.write_chunks(&mut metas).map_err(chunk_err)?;
        for (chunk, written) in entry.chunks.iter_mut().zip(&metas) {
            chunk.ref_id = written.ref_id;
        }
    }
    chunk_writer.close().map_err(chunk_err)?;

    let mut writer = IndexWriter::new(dir.join(INDEX_FILENAME))?;
    for symbol in symbols {
        writer.add_symbol(symbol)?;
    }
    for (idx, entry) in series.iter().enumerate() {
        let labels =
            Labels::from_sorted_pairs(entry.labels.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        let chunks: Vec<_> = entry
            .chunks
            .iter()
            .map(|chunk| mimir_tsdb::chunks_block::ChunkMeta {
                ref_id: chunk.ref_id,
                min_time: chunk.min_time,
                max_time: chunk.max_time,
                chunk: None,
            })
            .collect();
        writer.add_series(idx as u64, &labels, &chunks)?;
    }
    writer.close()?;
    meta.write_to_dir(dir)?;
    Ok(())
}

/// Reads all series and raw chunk payloads from a block written by write_block or Go TSDB.
pub fn read_block_series(dir: impl AsRef<Path>) -> Result<Vec<SeriesEntry>, BlockIndexError> {
    let dir = dir.as_ref();
    let bytes = fs::read(dir.join(INDEX_FILENAME))?;
    let reader = IndexReader::from_bytes(bytes)?;
    read_series_and_chunks(dir, &reader)
}

fn read_series_and_chunks(
    dir: &Path,
    reader: &IndexReader,
) -> Result<Vec<SeriesEntry>, BlockIndexError> {
    let ids = reader.postings("", &[""])?;
    let chunk_metas = read_chunks_dir(&dir.join(CHUNKS_DIRNAME))?;
    let mut result = Vec::new();
    for id in ids {
        let (labels, metas) = reader.series(id)?;
        let labels = labels
            .iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let mut chunks = Vec::with_capacity(metas.len());
        for chunk in metas {
            let raw = chunk_metas
                .iter()
                .find(|c| c.ref_id == chunk.ref_id)
                .ok_or_else(|| {
                    BlockIndexError::Chunk(format!("chunk ref {} not found", chunk.ref_id))
                })?;
            chunks.push(ChunkMeta {
                ref_id: chunk.ref_id,
                min_time: chunk.min_time,
                max_time: chunk.max_time,
                chunk: raw.chunk.clone(),
            });
        }
        result.push(SeriesEntry { labels, chunks });
    }
    Ok(result)
}

/// Ported from block.rewrite (the subset used by Rewrite tests and callers): copy chunks
/// unless the ignore predicate rejects them, then rebuild the index and stats.
pub fn rewrite(
    source_dir: impl AsRef<Path>,
    dest_dir: impl AsRef<Path>,
    meta: &mut BlockMeta,
    mut ignore: impl FnMut(&ChunkMeta) -> bool,
) -> Result<(), BlockIndexError> {
    let source_dir = source_dir.as_ref();
    let reader = IndexReader::from_bytes(fs::read(source_dir.join(INDEX_FILENAME))?)?;
    let mut series = read_series_and_chunks(source_dir, &reader)?;
    let mut kept_series = Vec::new();
    for mut entry in series.drain(..) {
        entry.chunks.retain(|chunk| !ignore(chunk));
        if !entry.chunks.is_empty() {
            kept_series.push(entry);
        }
    }
    meta.stats = BlockStats::default();
    for entry in &kept_series {
        update_stats(&mut meta.stats, 1, &entry.chunks);
    }
    write_block_with_symbols(
        dest_dir.as_ref(),
        meta,
        &mut kept_series,
        &reader.symbols()?,
        DEFAULT_CHUNK_SEGMENT_SIZE,
    )
}

/// Ported from block.IgnoreCompleteOutsideChunk.
pub fn ignore_complete_outside_chunk(min_time: i64, max_time: i64, chunk: &ChunkMeta) -> bool {
    chunk.min_time > max_time || chunk.max_time < min_time
}

/// Ported from block.IgnoreIssue347OutsideChunk.
pub fn ignore_issue_347_outside_chunk(max_time: i64, chunk: &ChunkMeta) -> bool {
    chunk.min_time == max_time
}

/// Ported from block.IgnoreDuplicateOutsideChunk.
pub fn ignore_duplicate_outside_chunk(
    last: Option<&ChunkMeta>,
    current: &ChunkMeta,
) -> Result<bool, BlockIndexError> {
    let Some(last) = last else {
        return Ok(false);
    };
    if current.min_time > last.max_time {
        return Ok(false);
    }
    if current.min_time != last.min_time || current.max_time != last.max_time {
        return Err(BlockIndexError::Series(format!(
            "non-sequential chunks not equal: [{}, {}] and [{}, {}]",
            last.min_time, last.max_time, current.min_time, current.max_time
        )));
    }
    if last.chunk.data != current.chunk.data {
        return Err(BlockIndexError::Series(format!(
            "non-sequential chunks not equal: {last:?} and {current:?}"
        )));
    }
    Ok(true)
}

/// Public convenience for callers that need chunk files from a block directory.
pub fn block_chunks(dir: impl AsRef<Path>) -> Result<Vec<ChunkMeta>, BlockIndexError> {
    read_chunks_dir(&dir.as_ref().join(CHUNKS_DIRNAME))
}

/// Helper for tests: get the block ULID from a directory name.
pub fn block_id_from_dir(dir: impl AsRef<Path>) -> Result<Ulid, BlockIndexError> {
    let name = dir
        .as_ref()
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| BlockIndexError::OpenIndex("invalid block dir".to_string()))?;
    Ulid::from_string(name).map_err(|e| BlockIndexError::OpenIndex(e.to_string()))
}

/// Ensure std::io traits remain used when only helper APIs are exercised.
#[allow(dead_code)]
fn _io_marker<R: Read, W: Write>(_: R, _: W) {}
