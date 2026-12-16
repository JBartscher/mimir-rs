//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata.go.

use std::collections::HashMap;
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::Labels;

use crate::types::pool::{
    get_series_metadata_slice, put_series_metadata_slice, LabelsMemoryAccounting,
};
use crate::types::{Error, Matcher, SeriesMetadata};

pub(crate) trait SeriesMetadataSource {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error>;
}

/// One entry per range or extent; -1 means the series is not present in that range or extent.
pub(crate) type SourceSeriesIndices = Vec<i64>;

/// Go `mergeSeriesMetadataFromMultipleSources`: with a single source, the second value is empty.
pub(crate) fn merge_series_metadata_from_multiple_sources<S: SeriesMetadataSource>(
    sources: &mut [S],
    matchers: &[Matcher],
    tracker: &Arc<MemoryConsumptionTracker>,
) -> Result<(Vec<SeriesMetadata>, Vec<SourceSeriesIndices>), Error> {
    let source_count = sources.len();
    let mut all_series = sources[0].series_metadata(matchers, tracker)?;
    if source_count == 1 {
        return Ok((all_series, Vec::new()));
    }

    let new_output_series = |source_idx: usize, source_series_idx: usize| -> SourceSeriesIndices {
        (0..source_count)
            .map(|idx| {
                if idx == source_idx {
                    source_series_idx as i64
                } else {
                    -1
                }
            })
            .collect()
    };

    let mut output_series = Vec::with_capacity(all_series.len());
    let mut series_indices: HashMap<Labels, usize> = HashMap::with_capacity(all_series.len());
    for (series_idx, series) in all_series.iter().enumerate() {
        series_indices.insert(series.labels.clone(), series_idx);
        output_series.push(new_output_series(0, series_idx));
    }

    for source_idx in 1..source_count {
        let mut source_series = sources[source_idx].series_metadata(matchers, tracker)?;
        for (series_idx, series) in source_series.iter_mut().enumerate() {
            if let Some(&output_series_idx) = series_indices.get(&series.labels) {
                if series.drop_name != all_series[output_series_idx].drop_name {
                    return Err(Error::Message(format!(
                        "series with labels {} has conflicting drop name values in different ranges / extents",
                        series.labels
                    )));
                }
                output_series[output_series_idx][source_idx] = series_idx as i64;
                tracker.decrease_memory_consumption_for_labels_compat(&series.labels);
            } else {
                series_indices.insert(series.labels.clone(), all_series.len());
                if all_series.len() == all_series.capacity() {
                    let mut grown = get_series_metadata_slice(all_series.len() + 1, tracker)?;
                    grown.append(&mut all_series);
                    put_series_metadata_slice(&mut all_series, tracker);
                    all_series = grown;
                }
                all_series.push(std::mem::take(series));
                output_series.push(new_output_series(source_idx, series_idx));
            }
            *series = SeriesMetadata::default();
        }
        put_series_metadata_slice(&mut source_series, tracker);
    }

    Ok((all_series, output_series))
}
