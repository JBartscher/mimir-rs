//! Minimal Prometheus TSDB block reader used by the backfill verifiers.
//!
//! The verifier works on blocks produced by upstream Prometheus/Mimir, so it
//! must follow the upstream on-disk formats: BE32-framed postings lists and
//! chunk segments whose CRC covers the encoding byte.

use std::fs;
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeriesChunk {
    pub min_time: i64,
    pub max_time: i64,
    pub ref_id: u64,
    pub data: Vec<u8>,
    pub num_samples: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Series {
    pub labels: Vec<(String, String)>,
    pub chunks: Vec<SeriesChunk>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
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
    pub fn any_err(&self) -> Option<String> {
        let mut msgs = Vec::new();
        let critical =
            self.outside_chunks - (self.complete_outside_chunks + self.issue_347_outside_chunks);
        if critical > 0 {
            msgs.push(format!(
                "found {critical} chunks partially outside the block time range"
            ));
        }
        if self.complete_outside_chunks > 0 {
            msgs.push(format!(
                "found {} chunks completely outside the block time range",
                self.complete_outside_chunks
            ));
        }
        if self.index_format != 2 {
            msgs.push(format!(
                "index uses format {} which is not supported ([2] are supported)",
                self.index_format
            ));
        }
        if self.issue_347_outside_chunks > 0 {
            msgs.push(format!(
                "found {} chunks outside the block time range introduced by https://github.com/prometheus/tsdb/issues/347",
                self.issue_347_outside_chunks
            ));
        }
        if self.out_of_order_labels > 0 {
            msgs.push(format!(
                "index contains {} postings with out of order labels",
                self.out_of_order_labels
            ));
        }
        if self.out_of_order_chunks > 0 {
            let avg = self.out_of_order_chunks as f64 / self.out_of_order_series as f64;
            let dup = self.duplicated_chunks as f64 / self.out_of_order_chunks as f64;
            msgs.push(format!(
                "{}/{} series have an average of {avg:.3} out-of-order chunks: {dup:.3} of these are exact duplicates (in terms of data and time range)",
                self.out_of_order_series, self.total_series
            ));
        }
        (!msgs.is_empty()).then(|| msgs.join(", "))
    }
}

type LabelSet = Vec<(String, String)>;
type SeriesChunks = Vec<SeriesChunk>;

struct Toc {
    symbols: u64,
    series: u64,
    postings_table: u64,
}

fn be32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn be64(bytes: &[u8]) -> u64 {
    u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

fn read_uvarint(bytes: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *bytes
            .get(*pos)
            .ok_or_else(|| "unexpected end of varint".to_string())?;
        *pos += 1;
        if shift == 63 && byte > 1 {
            return Err("varint overflow".to_string());
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
        shift += 7;
        if shift >= 64 {
            return Err("varint overflow".to_string());
        }
    }
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> Result<i64, String> {
    let ux = read_uvarint(bytes, pos)?;
    let x = (ux >> 1) as i64;
    Ok(if ux & 1 != 0 { !x } else { x })
}

fn read_uvarint_bytes<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a [u8], String> {
    let len = read_uvarint(bytes, pos)? as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| "byte slice overflow".to_string())?;
    let out = bytes
        .get(*pos..end)
        .ok_or_else(|| "unexpected end of byte slice".to_string())?;
    *pos = end;
    Ok(out)
}

fn read_toc(bytes: &[u8]) -> Result<Toc, String> {
    const TOC_LEN: usize = 6 * 8 + 4;
    if bytes.len() < TOC_LEN {
        return Err(format!(
            "index file too small to contain a valid TOC (size: {}, minimum: {TOC_LEN})",
            bytes.len()
        ));
    }
    let start = bytes.len() - TOC_LEN;
    let payload = &bytes[start..start + 48];
    let expected = be32(&bytes[start + 48..start + 52]);
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(format!(
            "read TOC: index checksum mismatch (expected {expected:#x}, actual {actual:#x})"
        ));
    }
    Ok(Toc {
        symbols: be64(&payload[0..8]),
        series: be64(&payload[8..16]),
        postings_table: be64(&payload[40..48]),
    })
}

fn read_symbols(bytes: &[u8], toc: &Toc) -> Result<Vec<String>, String> {
    let start = usize::try_from(toc.symbols).map_err(|_| "symbols offset".to_string())?;
    let len = be32(
        bytes
            .get(start..start + 4)
            .ok_or_else(|| "missing symbol table length".to_string())?,
    ) as usize;
    let payload_start = start + 4;
    let payload_end = payload_start
        .checked_add(len)
        .ok_or_else(|| "symbol table overflow".to_string())?;
    let crc_end = payload_end
        .checked_add(4)
        .ok_or_else(|| "symbol table overflow".to_string())?;
    if crc_end > bytes.len() {
        return Err("symbol table past end".to_string());
    }
    let expected = be32(&bytes[payload_end..crc_end]);
    let payload = &bytes[payload_start..payload_end];
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(format!(
            "read symbols: index checksum mismatch (expected {expected:#x}, actual {actual:#x})"
        ));
    }
    let count = be32(
        payload
            .get(..4)
            .ok_or_else(|| "symbol table payload too short".to_string())?,
    ) as usize;
    let mut pos = 4usize;
    let mut symbols = Vec::with_capacity(count);
    for _ in 0..count {
        let raw =
            read_uvarint_bytes(payload, &mut pos).map_err(|err| format!("decode symbol: {err}"))?;
        symbols.push(
            std::str::from_utf8(raw)
                .map_err(|err| format!("invalid utf-8 symbol: {err}"))?
                .to_string(),
        );
    }
    Ok(symbols)
}

fn read_postings_blob(bytes: &[u8], offset: u64) -> Result<Vec<u64>, String> {
    let start = usize::try_from(offset).map_err(|_| "postings offset".to_string())?;
    let remaining = bytes
        .get(start..)
        .ok_or_else(|| "get all postings: postings offset past end".to_string())?;
    let be_len = be32(
        remaining
            .get(..4)
            .ok_or_else(|| "get all postings: missing length".to_string())?,
    ) as usize;
    let (payload, expected) = if be_len >= 4
        && be_len
            .checked_add(8)
            .is_some_and(|end| end <= remaining.len())
    {
        let payload = &remaining[4..4 + be_len];
        (payload, be32(&remaining[4 + be_len..8 + be_len]))
    } else {
        let mut pos = 0usize;
        let len = read_uvarint(remaining, &mut pos)? as usize;
        let body_end = pos
            .checked_add(len)
            .ok_or_else(|| "get all postings: postings length overflow".to_string())?;
        let crc_end = body_end
            .checked_add(4)
            .ok_or_else(|| "get all postings: postings crc overflow".to_string())?;
        let payload = remaining
            .get(pos..body_end)
            .ok_or_else(|| "get all postings: postings past end".to_string())?;
        let expected = be32(
            remaining
                .get(body_end..crc_end)
                .ok_or_else(|| "get all postings: missing checksum".to_string())?,
        );
        (payload, expected)
    };
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(format!(
            "get all postings: decode postings: index checksum mismatch (expected {expected:#x}, actual {actual:#x})"
        ));
    }
    if payload.len() < 4 {
        return Err("get all postings: decode postings: postings body too short".to_string());
    }
    let count = be32(&payload[..4]) as usize;
    let ids_end = 4usize
        .checked_add(
            count
                .checked_mul(4)
                .ok_or_else(|| "get all postings: postings count overflow".to_string())?,
        )
        .ok_or_else(|| "get all postings: postings count overflow".to_string())?;
    if ids_end > payload.len() {
        return Err(format!(
            "get all postings: decode postings: unexpected postings length, should be {} bytes for {} postings, got {} bytes",
            4 * count,
            count,
            payload.len().saturating_sub(4)
        ));
    }
    Ok((0..count)
        .map(|index| be32(&payload[4 + index * 4..8 + index * 4]) as u64)
        .collect())
}

fn all_postings(bytes: &[u8], toc: &Toc) -> Result<Vec<u64>, String> {
    let start = usize::try_from(toc.postings_table).map_err(|_| "postings table".to_string())?;
    let len = be32(
        bytes
            .get(start..start + 4)
            .ok_or_else(|| "get all postings: missing postings table length".to_string())?,
    ) as usize;
    let payload_start = start + 4;
    let payload_end = payload_start
        .checked_add(len)
        .ok_or_else(|| "get all postings: postings table overflow".to_string())?;
    let crc_end = payload_end
        .checked_add(4)
        .ok_or_else(|| "get all postings: postings table overflow".to_string())?;
    let payload = bytes
        .get(payload_start..payload_end)
        .ok_or_else(|| "get all postings: postings table past end".to_string())?;
    let expected = be32(
        bytes
            .get(payload_end..crc_end)
            .ok_or_else(|| "get all postings: missing table checksum".to_string())?,
    );
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(format!(
            "get all postings: index checksum mismatch (expected {expected:#x}, actual {actual:#x})"
        ));
    }
    let count = be32(
        payload
            .get(..4)
            .ok_or_else(|| "get all postings: postings table payload too short".to_string())?,
    ) as usize;
    let mut pos = 4usize;
    let mut all_offsets = Vec::new();
    for _ in 0..count {
        let key_count = read_uvarint(payload, &mut pos)?;
        if key_count != 2 {
            return Err(format!(
                "get all postings: unexpected number of keys for postings offset table {key_count}"
            ));
        }
        let name = read_uvarint_bytes(payload, &mut pos)?;
        let value = read_uvarint_bytes(payload, &mut pos)?;
        let offset = read_uvarint(payload, &mut pos)?;
        if name.is_empty() && value.is_empty() {
            all_offsets.push(offset);
        }
    }
    let mut result = Vec::new();
    for offset in all_offsets {
        result.extend(read_postings_blob(bytes, offset)?);
    }
    Ok(result)
}

fn read_series_entry(
    bytes: &[u8],
    symbols: &[String],
    series_offset: u64,
) -> Result<(LabelSet, SeriesChunks), String> {
    let start = usize::try_from(series_offset).map_err(|_| "series offset".to_string())?;
    let mut pos = start;
    let len = read_uvarint(bytes, &mut pos)? as usize;
    let body_start = pos;
    let body_end = body_start
        .checked_add(len)
        .ok_or_else(|| "series length overflow".to_string())?;
    let crc_end = body_end
        .checked_add(4)
        .ok_or_else(|| "series crc overflow".to_string())?;
    if crc_end > bytes.len() {
        return Err("read series: series past end".to_string());
    }
    let body = &bytes[body_start..body_end];
    let expected = be32(&bytes[body_end..crc_end]);
    let actual = crc32c::crc32c(body);
    if expected != actual {
        return Err(format!(
            "read series: index checksum mismatch (expected {expected:#x}, actual {actual:#x})"
        ));
    }
    let mut pos = 0usize;
    let label_count = read_uvarint(body, &mut pos)?;
    let mut labels = Vec::with_capacity(label_count as usize);
    for _ in 0..label_count {
        let name_idx = read_uvarint(body, &mut pos)? as u32;
        let value_idx = read_uvarint(body, &mut pos)? as u32;
        labels.push((
            symbols
                .get(name_idx as usize)
                .ok_or_else(|| format!("unknown symbol offset {name_idx}"))?
                .clone(),
            symbols
                .get(value_idx as usize)
                .ok_or_else(|| format!("unknown symbol offset {value_idx}"))?
                .clone(),
        ));
    }
    let chunk_count = read_uvarint(body, &mut pos)?;
    let mut chunks = Vec::with_capacity(chunk_count as usize);
    if chunk_count > 0 {
        let first_min = read_varint(body, &mut pos)?;
        let first_delta = read_uvarint(body, &mut pos)? as i64;
        let first_ref = read_uvarint(body, &mut pos)?;
        let mut min_time = first_min;
        let mut max_time = first_min.wrapping_add(first_delta);
        let mut ref_id = first_ref;
        chunks.push(SeriesChunk {
            min_time,
            max_time,
            ref_id,
            data: Vec::new(),
            num_samples: 0,
        });
        let mut prev_max = max_time;
        for _ in 1..chunk_count {
            let delta_min = read_uvarint(body, &mut pos)? as i64;
            let delta_max = read_uvarint(body, &mut pos)? as i64;
            min_time = prev_max.wrapping_add(delta_min);
            max_time = min_time.wrapping_add(delta_max);
            ref_id = ref_id.wrapping_add(read_varint(body, &mut pos)? as u64);
            chunks.push(SeriesChunk {
                min_time,
                max_time,
                ref_id,
                data: Vec::new(),
                num_samples: 0,
            });
            prev_max = max_time;
        }
    }
    Ok((labels, chunks))
}

fn read_chunk_segments(dir: &Path) -> Result<Vec<SeriesChunk>, String> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).map_err(|err| format!("failed to read chunks dir: {err}"))? {
        let entry = entry.map_err(|err| err.to_string())?;
        let name = entry.file_name();
        let Some(seq) = name.to_str().and_then(|name| name.parse::<u32>().ok()) else {
            continue;
        };
        files.push((seq, entry.path()));
    }
    files.sort_by_key(|(seq, _)| *seq);
    let mut result = Vec::new();
    for (index, (_, path)) in files.into_iter().enumerate() {
        let bytes = fs::read(path).map_err(|err| err.to_string())?;
        if bytes.len() < 8 {
            return Err("chunk segment header too short".to_string());
        }
        if be32(&bytes[..4]) != 0x85BD_40DD {
            return Err("invalid chunk segment magic".to_string());
        }
        let mut pos = 8usize;
        while pos < bytes.len() {
            let mut vp = pos;
            let data_len = read_uvarint(&bytes, &mut vp)? as usize;
            if vp >= bytes.len() {
                break;
            }
            let data_start = vp + 1;
            let data_end = data_start
                .checked_add(data_len)
                .ok_or_else(|| "chunk length overflow".to_string())?;
            let crc_end = data_end
                .checked_add(4)
                .ok_or_else(|| "chunk crc overflow".to_string())?;
            if crc_end > bytes.len() {
                return Err("chunk past segment end".to_string());
            }
            let expected = be32(&bytes[data_end..crc_end]);
            let actual = crc32c::crc32c(&bytes[vp..data_end]);
            if expected != actual {
                return Err(format!(
                    "chunk checksum mismatch (expected {expected:#x}, actual {actual:#x})"
                ));
            }
            let data = bytes[data_start..data_end].to_vec();
            if data.len() < 2 {
                return Err(format!("chunk {pos}: chunk header too short"));
            }
            result.push(SeriesChunk {
                min_time: 0,
                max_time: 0,
                ref_id: ((index as u64) << 32) | pos as u64,
                num_samples: u16::from_be_bytes([data[0], data[1]]) as u64,
                data,
            });
            pos = crc_end;
        }
    }
    Ok(result)
}

pub fn read_series(dir: &Path) -> Result<Vec<Series>, String> {
    let index = fs::read(dir.join("index")).map_err(|err| format!("open index file: {err}"))?;
    let toc = read_toc(&index)?;
    let symbols = read_symbols(&index, &toc)?;
    let postings = all_postings(&index, &toc)?;
    let chunks = read_chunk_segments(&dir.join("chunks"))?;
    let mut series = Vec::new();
    for id in postings {
        let (labels, mut refs) = read_series_entry(&index, &symbols, id * 16)?;
        for chunk in &mut refs {
            let raw = chunks
                .iter()
                .find(|candidate| candidate.ref_id == chunk.ref_id)
                .ok_or_else(|| format!("chunk ref {} not found", chunk.ref_id))?;
            chunk.data = raw.data.clone();
            chunk.num_samples = raw.num_samples;
        }
        series.push(Series {
            labels,
            chunks: refs,
        });
    }
    Ok(series)
}

pub fn health_stats(
    dir: &Path,
    min_time: i64,
    max_time: i64,
    check_chunks: bool,
) -> Result<HealthStats, String> {
    let index = fs::read(dir.join("index")).map_err(|err| format!("open index file: {err}"))?;
    let toc = read_toc(&index)?;
    let version = *index
        .get(4)
        .ok_or_else(|| "open index file: missing version".to_string())?;
    let mut stats = HealthStats {
        index_format: version,
        ..Default::default()
    };
    stats.symbol_table_size = if toc.series <= toc.symbols {
        return Err(format!(
            "read symbol table size: invalid TOC: series offset ({}) before symbols offset ({})",
            toc.series, toc.symbols
        ));
    } else {
        toc.series - toc.symbols
    };
    let symbols =
        read_symbols(&index, &toc).map_err(|err| format!("read symbol table size: {err}"))?;
    let postings = all_postings(&index, &toc)?;
    let chunk_data = if check_chunks {
        Some(read_chunk_segments(&dir.join("chunks"))?)
    } else {
        None
    };
    let mut last_labels: Vec<(String, String)> = Vec::new();
    for id in postings {
        let (labels, chunks) = read_series_entry(&index, &symbols, id * 16)?;
        stats.total_series += 1;
        if labels.is_empty() {
            return Err(format!("empty label set detected for series {id}"));
        }
        if !last_labels.is_empty() && labels <= last_labels {
            return Err(format!(
                "series {labels:?} out of order; previous {last_labels:?}"
            ));
        }
        let mut last_name = String::new();
        for (index, (name, _)) in labels.iter().enumerate() {
            if index > 0 && name < &last_name {
                stats.out_of_order_labels += 1;
            }
            last_name = name.clone();
        }
        if chunks.is_empty() {
            return Err(format!("empty chunks for series {id}"));
        }
        if let Some(all_chunks) = &chunk_data {
            for chunk in &chunks {
                let raw = all_chunks
                    .iter()
                    .find(|candidate| candidate.ref_id == chunk.ref_id)
                    .ok_or_else(|| format!("chunk ref {} not found", chunk.ref_id))?;
                if raw.data.is_empty() {
                    return Err(format!("empty chunk {}", chunk.ref_id));
                }
                if raw.num_samples == 0 {
                    return Err(format!("no samples found in chunk {}", chunk.ref_id));
                }
            }
        }
        let mut out_of_order = 0i64;
        for (index, chunk) in chunks.iter().enumerate() {
            if chunk.min_time < min_time || chunk.max_time > max_time {
                stats.outside_chunks += 1;
                if chunk.min_time > max_time || chunk.max_time < min_time {
                    stats.complete_outside_chunks += 1;
                } else if chunk.min_time == max_time {
                    stats.issue_347_outside_chunks += 1;
                }
            }
            if index == 0 {
                continue;
            }
            let previous = &chunks[index - 1];
            if chunk.min_time > previous.max_time {
                continue;
            }
            if chunk.min_time == previous.min_time && chunk.max_time == previous.max_time {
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

pub fn verify_block(
    dir: &Path,
    min_time: i64,
    max_time: i64,
    check_chunks: bool,
) -> Result<(), String> {
    let stats = health_stats(dir, min_time, max_time, check_chunks)?;
    match stats.any_err() {
        Some(err) => Err(format!("error validating block: {err}")),
        None => Ok(()),
    }
}

pub fn check_block_on_disk(
    dir: &Path,
    meta: &crate::backfill::verify::types::BlockMeta,
    check_chunks: bool,
) -> Result<(), String> {
    let mut size = 0i64;
    for file in &meta.thanos.files {
        let path = dir.join(&file.rel_path);
        let stat = fs::metadata(&path)
            .map_err(|err| format!("failed to stat {}: {err}", file.rel_path))?;
        if !stat.is_file() {
            return Err(format!("not a file: {}", file.rel_path));
        }
        if file.rel_path != "meta.json" && stat.len() != file.size_bytes.max(0) as u64 {
            return Err(format!("file size mismatch for {}", file.rel_path));
        }
        if file.size_bytes >= 0 {
            size = size.saturating_add(file.size_bytes);
        }
    }
    verify_block(dir, meta.min_time, meta.max_time, check_chunks)
}
