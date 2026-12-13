//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata.go.

use std::collections::HashMap;
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::data::SeriesMetadata;
use crate::types::operator::{Error, Matcher};
use crate::types::pool::LabelsMemoryAccounting;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitOrCacheOutputSeries {
    pub source_series_indices: Vec<i64>,
}

pub trait SeriesMetadataSource {
    fn series_metadata(&self, matchers: &[Matcher]) -> Result<Vec<SeriesMetadata>, Error>;
}

pub trait SeriesMetadataSourceMut {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error>;
}

fn labels_key(series: &SeriesMetadata, buffer: &mut Vec<u8>) -> Vec<u8> {
    series.labels.bytes(buffer);
    buffer.clone()
}

fn merge_metadata(
    all_series: Vec<SeriesMetadata>,
    source_series: Vec<Vec<SeriesMetadata>>,
) -> Result<(Vec<SeriesMetadata>, Vec<SplitOrCacheOutputSeries>), Error> {
    if source_series.len() < 2 {
        return Ok((all_series, Vec::new()));
    }

    let mut output_series = Vec::new();
    let mut series_indices: HashMap<Vec<u8>, usize> = HashMap::with_capacity(all_series.len());
    let mut label_bytes = Vec::new();
    let mut merged = all_series;

    for (series_idx, series) in merged.iter().enumerate() {
        series_indices.insert(labels_key(series, &mut label_bytes), series_idx);
        let mut source_series_indices = vec![-1; source_series.len()];
        source_series_indices[0] = series_idx as i64;
        output_series.push(SplitOrCacheOutputSeries {
            source_series_indices,
        });
    }

    let source_count = source_series.len();
    for (source_idx, source) in source_series.into_iter().enumerate().skip(1) {
        for (series_idx, series) in source.into_iter().enumerate() {
            let key = labels_key(&series, &mut label_bytes);
            if let Some(output_idx) = series_indices.get(&key).copied() {
                if series.drop_name != merged[output_idx].drop_name {
                    return Err(format!(
                        "series with labels {} has conflicting drop name values in different ranges / extents",
                        series.labels
                    )
                    .into());
                }
                output_series[output_idx].source_series_indices[source_idx] = series_idx as i64;
            } else {
                series_indices.insert(key, merged.len());
                let mut source_series_indices = vec![-1; source_count];
                source_series_indices[source_idx] = series_idx as i64;
                output_series.push(SplitOrCacheOutputSeries {
                    source_series_indices,
                });
                merged.push(series);
            }
        }
    }

    Ok((merged, output_series))
}

pub fn merge_series_metadata_from_sources<S: SeriesMetadataSource>(
    sources: &[S],
    matchers: &[Matcher],
) -> Result<(Vec<SeriesMetadata>, Vec<SplitOrCacheOutputSeries>), Error> {
    if sources.is_empty() {
        return Err("sources must not be empty".into());
    }

    let all_series = sources[0].series_metadata(matchers)?;
    if sources.len() == 1 {
        return Ok((all_series, Vec::new()));
    }

    let mut source_series = Vec::with_capacity(sources.len());
    source_series.push(all_series.clone());
    for source in sources.iter().skip(1) {
        source_series.push(source.series_metadata(matchers)?);
    }
    merge_metadata(all_series, source_series)
}

fn merge_metadata_tracked(
    source_series: Vec<Vec<SeriesMetadata>>,
    tracker: &Arc<MemoryConsumptionTracker>,
) -> Result<(Vec<SeriesMetadata>, Vec<SplitOrCacheOutputSeries>), Error> {
    if source_series.len() < 2 {
        return Ok((
            source_series.into_iter().next().unwrap_or_default(),
            Vec::new(),
        ));
    }

    let mut source_series = source_series;
    let mut all_series = std::mem::take(&mut source_series[0]);
    let mut output_series = Vec::new();
    let mut series_indices: HashMap<Vec<u8>, usize> = HashMap::with_capacity(all_series.len());
    let mut label_bytes = Vec::new();

    for (series_idx, series) in all_series.iter().enumerate() {
        series_indices.insert(labels_key(series, &mut label_bytes), series_idx);
        let mut source_series_indices = vec![-1; source_series.len()];
        source_series_indices[0] = series_idx as i64;
        output_series.push(SplitOrCacheOutputSeries {
            source_series_indices,
        });
    }

    for source_idx in 1..source_series.len() {
        let mut source = std::mem::take(&mut source_series[source_idx]);
        for (series_idx, slot) in source.iter_mut().enumerate() {
            let series = std::mem::take(slot);
            let key = labels_key(&series, &mut label_bytes);
            if let Some(output_idx) = series_indices.get(&key).copied() {
                if series.drop_name != all_series[output_idx].drop_name {
                    return Err(format!(
                        "series with labels {} has conflicting drop name values in different ranges / extents",
                        series.labels
                    )
                    .into());
                }
                output_series[output_idx].source_series_indices[source_idx] = series_idx as i64;
                tracker.decrease_memory_consumption_for_labels_compat(&series.labels);
            } else {
                series_indices.insert(key, all_series.len());
                let mut source_series_indices = vec![-1; source_series.len()];
                source_series_indices[source_idx] = series_idx as i64;
                output_series.push(SplitOrCacheOutputSeries {
                    source_series_indices,
                });
                all_series.push(series);
            }
        }
        crate::types::pool::put_series_metadata_slice(&mut source, tracker);
    }

    Ok((all_series, output_series))
}

pub fn merge_series_metadata_from_sources_mut<S: SeriesMetadataSourceMut>(
    sources: &mut [S],
    matchers: &[Matcher],
    tracker: &Arc<MemoryConsumptionTracker>,
) -> Result<(Vec<SeriesMetadata>, Vec<SplitOrCacheOutputSeries>), Error> {
    if sources.is_empty() {
        return Err("sources must not be empty".into());
    }

    let mut source_series = Vec::with_capacity(sources.len());
    for source in sources.iter_mut() {
        source_series.push(source.series_metadata(matchers, tracker)?);
    }
    if sources.len() == 1 {
        return Ok((source_series.remove(0), Vec::new()));
    }
    merge_metadata_tracked(source_series, tracker)
}

pub fn merge_series_metadata_from_metadata_sources(
    source_series: Vec<Vec<SeriesMetadata>>,
) -> Result<(Vec<SeriesMetadata>, Vec<SplitOrCacheOutputSeries>), Error> {
    if source_series.is_empty() {
        return Err("sources must not be empty".into());
    }
    if source_series.len() == 1 {
        return Ok((
            source_series.into_iter().next().unwrap_or_default(),
            Vec::new(),
        ));
    }
    let all_series = source_series[0].clone();
    merge_metadata(all_series, source_series)
}

pub fn merge_series_metadata_from_metadata_sources_tracked(
    source_series: Vec<Vec<SeriesMetadata>>,
    tracker: &Arc<MemoryConsumptionTracker>,
) -> Result<(Vec<SeriesMetadata>, Vec<SplitOrCacheOutputSeries>), Error> {
    if source_series.is_empty() {
        return Err("sources must not be empty".into());
    }
    if source_series.len() == 1 {
        return Ok((
            source_series.into_iter().next().unwrap_or_default(),
            Vec::new(),
        ));
    }
    merge_metadata_tracked(source_series, tracker)
}

pub fn merge_series_metadata(
    sources: &[Vec<SeriesMetadata>],
) -> (Vec<SeriesMetadata>, Vec<Vec<i64>>) {
    // Compatibility helper used by callers that only need label-level merging.
    if sources.is_empty() {
        return (Vec::new(), Vec::new());
    }
    if sources.len() == 1 {
        return (sources[0].clone(), Vec::new());
    }

    let mut merged = Vec::new();
    let mut output: Vec<Vec<i64>> = Vec::new();
    let mut indices: HashMap<Vec<u8>, usize> = HashMap::new();
    let mut label_bytes = Vec::new();
    for (source_idx, source) in sources.iter().enumerate() {
        for (series_idx, series) in source.iter().enumerate() {
            series.labels.bytes(&mut label_bytes);
            let key = label_bytes.clone();
            if let Some(output_idx) = indices.get(&key).copied() {
                output[output_idx][source_idx] = series_idx as i64;
            } else {
                indices.insert(key, merged.len());
                let mut mapping = vec![-1; sources.len()];
                mapping[source_idx] = series_idx as i64;
                output.push(mapping);
                merged.push(series.clone());
            }
        }
    }
    (merged, output)
}
