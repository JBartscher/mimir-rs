//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/series_merging.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    pool::{get_fpoint_slice, get_hpoint_slice},
    Error, FPoint, HPoint, InstantVectorSeriesData,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeConflict {
    pub first_conflicting_series_index: usize,
    pub second_conflicting_series_index: Option<usize>,
    pub description: String,
    pub timestamp: i64,
}

#[allow(clippy::too_many_arguments)]
pub fn merge_series(
    mut data: Vec<InstantVectorSeriesData>,
    mut source_series_indices: Vec<usize>,
    tracker: &MemoryConsumptionTracker,
) -> Result<(InstantVectorSeriesData, Option<MergeConflict>), Error> {
    if data.len() == 1 {
        return Ok((data.pop().unwrap_or_default(), None));
    }
    if data.is_empty() {
        return Ok((InstantVectorSeriesData::default(), None));
    }

    let (floats, conflict) = merge_floats(&mut data, &mut source_series_indices, tracker)?;
    if let Some(conflict) = conflict {
        return Ok((InstantVectorSeriesData::default(), Some(conflict)));
    }

    let (histograms, conflict) = merge_histograms(&mut data, &mut source_series_indices, tracker)?;
    if let Some(conflict) = conflict {
        return Ok((InstantVectorSeriesData::default(), Some(conflict)));
    }

    let mut float_idx = 0;
    let mut histogram_idx = 0;
    while float_idx < floats.len() && histogram_idx < histograms.len() {
        if floats[float_idx].t == histograms[histogram_idx].t {
            return Ok((
                InstantVectorSeriesData::default(),
                Some(MergeConflict {
                    first_conflicting_series_index: source_series_indices
                        .first()
                        .copied()
                        .unwrap_or(0),
                    second_conflicting_series_index: None,
                    description: "both float and histogram samples".to_string(),
                    timestamp: floats[float_idx].t,
                }),
            ));
        }
        if floats[float_idx].t < histograms[histogram_idx].t {
            float_idx += 1;
        } else {
            histogram_idx += 1;
        }
    }

    Ok((InstantVectorSeriesData { floats, histograms }, None))
}

fn sort_side<F>(
    data: &mut [InstantVectorSeriesData],
    source_series_indices: &mut [usize],
    first_timestamp: F,
) where
    F: Fn(&InstantVectorSeriesData) -> Option<i64>,
{
    let mut pairs: Vec<_> = data
        .iter_mut()
        .map(std::mem::take)
        .zip(source_series_indices.iter().copied())
        .collect();
    pairs.sort_by(
        |a, b| match (first_timestamp(&a.0), first_timestamp(&b.0)) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some(_), None) => std::cmp::Ordering::Less,
            (Some(a_t), Some(b_t)) => a_t.cmp(&b_t),
        },
    );
    for (idx, (series, source_idx)) in pairs.into_iter().enumerate() {
        data[idx] = series;
        source_series_indices[idx] = source_idx;
    }
}

fn merge_floats(
    data: &mut [InstantVectorSeriesData],
    source_series_indices: &mut [usize],
    tracker: &MemoryConsumptionTracker,
) -> Result<(Vec<FPoint>, Option<MergeConflict>), Error> {
    if data.len() == 1 {
        return Ok((std::mem::take(&mut data[0].floats), None));
    }
    if data.is_empty() {
        return Ok((Vec::new(), None));
    }

    sort_side(data, source_series_indices, |series| {
        series.floats.first().map(|point| point.t)
    });

    if data[0].floats.is_empty() {
        return Ok((Vec::new(), None));
    }

    let mut merged_size = data[0].floats.len();
    let mut remaining_series_with_floats = 1;
    let mut have_overlaps = false;

    for idx in 0..data.len() - 1 {
        if data[idx + 1].floats.is_empty() {
            continue;
        }
        merged_size += data[idx + 1].floats.len();
        remaining_series_with_floats += 1;
        if data[idx].floats.last().map(|p| p.t).unwrap_or(i64::MIN)
            >= data[idx + 1]
                .floats
                .first()
                .map(|p| p.t)
                .unwrap_or(i64::MAX)
        {
            have_overlaps = true;
        }
    }

    if remaining_series_with_floats == 1 {
        return Ok((std::mem::take(&mut data[0].floats), None));
    }

    let mut output = get_fpoint_slice(merged_size, tracker)?;
    if !have_overlaps {
        for series in data.iter() {
            output.extend_from_slice(&series.floats);
        }
        return Ok((output, None));
    }

    loop {
        if remaining_series_with_floats == 1 {
            for series in data.iter() {
                if !series.floats.is_empty() {
                    output.extend_from_slice(&series.floats);
                    return Ok((output, None));
                }
            }
        }

        let mut next_t = i64::MAX;
        let mut source_series_index_in_data = None;
        for (series_index_in_data, series) in data.iter().enumerate() {
            let Some(next_point) = series.floats.first() else {
                continue;
            };
            if next_point.t == next_t {
                let first = source_series_index_in_data
                    .and_then(|idx| source_series_indices.get(idx).copied())
                    .unwrap_or(0);
                let second = source_series_indices
                    .get(series_index_in_data)
                    .copied()
                    .unwrap_or(0);
                return Ok((
                    Vec::new(),
                    Some(MergeConflict {
                        first_conflicting_series_index: first,
                        second_conflicting_series_index: Some(second),
                        description: "duplicate series".to_string(),
                        timestamp: next_t,
                    }),
                ));
            }
            if next_point.t < next_t {
                next_t = next_point.t;
                source_series_index_in_data = Some(series_index_in_data);
            }
        }

        let Some(chosen) = source_series_index_in_data else {
            return Ok((output, None));
        };
        if data[chosen].floats.is_empty() {
            return Ok((output, None));
        }
        output.push(data[chosen].floats[0]);
        data[chosen].floats.remove(0);
        if data[chosen].floats.is_empty() {
            remaining_series_with_floats -= 1;
        }
    }
}

fn clear_histograms(data: &mut [InstantVectorSeriesData]) {
    for point in data
        .iter_mut()
        .flat_map(|series| series.histograms.iter_mut())
    {
        point.h = None;
    }
}

fn merge_histograms(
    data: &mut [InstantVectorSeriesData],
    source_series_indices: &mut [usize],
    tracker: &MemoryConsumptionTracker,
) -> Result<(Vec<HPoint>, Option<MergeConflict>), Error> {
    if data.len() == 1 {
        return Ok((std::mem::take(&mut data[0].histograms), None));
    }
    if data.is_empty() {
        return Ok((Vec::new(), None));
    }

    sort_side(data, source_series_indices, |series| {
        series.histograms.first().map(|point| point.t)
    });

    if data[0].histograms.is_empty() {
        return Ok((Vec::new(), None));
    }

    let mut merged_size = data[0].histograms.len();
    let mut remaining_series_with_histograms = 1;
    let mut have_overlaps = false;

    for idx in 0..data.len() - 1 {
        if data[idx + 1].histograms.is_empty() {
            continue;
        }
        merged_size += data[idx + 1].histograms.len();
        remaining_series_with_histograms += 1;
        if data[idx].histograms.last().map(|p| p.t).unwrap_or(i64::MIN)
            >= data[idx + 1]
                .histograms
                .first()
                .map(|p| p.t)
                .unwrap_or(i64::MAX)
        {
            have_overlaps = true;
        }
    }

    if remaining_series_with_histograms == 1 {
        let result = std::mem::take(&mut data[0].histograms);
        clear_histograms(data);
        return Ok((result, None));
    }

    let mut output = get_hpoint_slice(merged_size, tracker)?;
    if !have_overlaps {
        for series in data.iter() {
            for point in &series.histograms {
                output.push(HPoint {
                    t: point.t,
                    h: point.h.as_ref().map(|h| Arc::new((**h).clone())),
                });
            }
        }
        clear_histograms(data);
        return Ok((output, None));
    }

    loop {
        if remaining_series_with_histograms == 1 {
            for series in data.iter() {
                if !series.histograms.is_empty() {
                    for point in &series.histograms {
                        output.push(HPoint {
                            t: point.t,
                            h: point.h.as_ref().map(|h| Arc::new((**h).clone())),
                        });
                    }
                    clear_histograms(data);
                    return Ok((output, None));
                }
            }
        }

        let mut next_t = i64::MAX;
        let mut source_series_index_in_data = None;
        for (series_index_in_data, series) in data.iter().enumerate() {
            let Some(next_point) = series.histograms.first() else {
                continue;
            };
            if next_point.t == next_t {
                let first = source_series_index_in_data
                    .and_then(|idx| source_series_indices.get(idx).copied())
                    .unwrap_or(0);
                let second = source_series_indices
                    .get(series_index_in_data)
                    .copied()
                    .unwrap_or(0);
                return Ok((
                    Vec::new(),
                    Some(MergeConflict {
                        first_conflicting_series_index: first,
                        second_conflicting_series_index: Some(second),
                        description: "duplicate series".to_string(),
                        timestamp: next_t,
                    }),
                ));
            }
            if next_point.t < next_t {
                next_t = next_point.t;
                source_series_index_in_data = Some(series_index_in_data);
            }
        }

        let Some(chosen) = source_series_index_in_data else {
            return Ok((output, None));
        };
        if data[chosen].histograms.is_empty() {
            return Ok((output, None));
        }
        let point = data[chosen].histograms.remove(0);
        output.push(HPoint {
            t: point.t,
            h: point.h.as_ref().map(|h| Arc::new((**h).clone())),
        });
        if data[chosen].histograms.is_empty() {
            remaining_series_with_histograms -= 1;
        }
    }
}
