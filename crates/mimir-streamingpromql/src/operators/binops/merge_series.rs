//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/series_merging.go.

use std::cmp::Ordering;

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::data::{FPoint, HPoint, InstantVectorSeriesData};
use crate::types::operator::Error;
use crate::types::pool::{get_fpoint_slice, get_hpoint_slice};

#[derive(Clone, Debug)]
pub struct MergeConflict {
    pub first_conflicting_series_index: usize,
    pub second_conflicting_series_index: isize,
    pub description: String,
    pub timestamp: i64,
}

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

    let (floats, conflict) = merge_one_side_floats(&mut data, &mut source_series_indices, tracker)?;
    if conflict.is_some() {
        return Ok((InstantVectorSeriesData::default(), conflict));
    }
    let (histograms, conflict) =
        merge_one_side_histograms(&mut data, &mut source_series_indices, tracker)?;
    if conflict.is_some() {
        return Ok((InstantVectorSeriesData::default(), conflict));
    }

    let mut fi = 0;
    let mut hi = 0;
    while fi < floats.len() && hi < histograms.len() {
        if floats[fi].t == histograms[hi].t {
            return Ok((
                InstantVectorSeriesData::default(),
                Some(MergeConflict {
                    first_conflicting_series_index: source_series_indices[0],
                    second_conflicting_series_index: -1,
                    description: "both float and histogram samples".to_string(),
                    timestamp: floats[fi].t,
                }),
            ));
        }
        if floats[fi].t < histograms[hi].t {
            fi += 1;
        } else {
            hi += 1;
        }
    }

    Ok((InstantVectorSeriesData { floats, histograms }, None))
}

fn merge_one_side_floats(
    data: &mut [InstantVectorSeriesData],
    indices: &mut [usize],
    tracker: &MemoryConsumptionTracker,
) -> Result<(Vec<FPoint>, Option<MergeConflict>), Error> {
    let mut order: Vec<usize> = (0..data.len()).collect();
    order.sort_by(|&a, &b| compare_first_float(&data[a], &data[b], data, indices));
    reorder(data, indices, &order);

    if data.first().is_none_or(|d| d.floats.is_empty()) {
        return Ok((Vec::new(), None));
    }

    let mut merged_size = data[0].floats.len();
    let mut remaining = 1;
    let mut overlaps = false;
    for i in 0..data.len() - 1 {
        let first = &data[i];
        let second = &data[i + 1];
        if second.floats.is_empty() {
            continue;
        }
        merged_size += second.floats.len();
        remaining += 1;
        if first.floats[first.floats.len() - 1].t >= second.floats[0].t {
            overlaps = true;
        }
    }

    if remaining == 1 {
        return Ok((std::mem::take(&mut data[0].floats), None));
    }

    let mut output = get_fpoint_slice(merged_size, tracker)?;
    if !overlaps {
        for d in data.iter_mut().take(remaining) {
            output.extend_from_slice(&d.floats);
        }
        return Ok((output, None));
    }

    let mut active = remaining;
    loop {
        if active == 1 {
            for d in data.iter_mut().take(remaining) {
                output.extend_from_slice(&d.floats);
                d.floats.clear();
            }
            return Ok((output, None));
        }
        let mut next_t = i64::MAX;
        let mut source = usize::MAX;
        for (idx, d) in data.iter().take(remaining).enumerate() {
            let Some(point) = d.floats.first() else {
                continue;
            };
            if point.t == next_t {
                let conflict = MergeConflict {
                    first_conflicting_series_index: indices[source],
                    second_conflicting_series_index: indices[idx] as isize,
                    description: "duplicate series".to_string(),
                    timestamp: next_t,
                };
                return Ok((Vec::new(), Some(conflict)));
            }
            if point.t < next_t {
                next_t = point.t;
                source = idx;
            }
        }
        if source == usize::MAX {
            return Ok((output, None));
        }
        let point = data[source].floats.remove(0);
        output.push(point);
        if data[source].floats.is_empty() {
            active -= 1;
        }
    }
}

fn merge_one_side_histograms(
    data: &mut [InstantVectorSeriesData],
    indices: &mut [usize],
    tracker: &MemoryConsumptionTracker,
) -> Result<(Vec<HPoint>, Option<MergeConflict>), Error> {
    let mut order: Vec<usize> = (0..data.len()).collect();
    order.sort_by(|&a, &b| compare_first_histogram(&data[a], &data[b], data, indices));
    reorder(data, indices, &order);

    if data.first().is_none_or(|d| d.histograms.is_empty()) {
        return Ok((Vec::new(), None));
    }

    let mut merged_size = data[0].histograms.len();
    let mut remaining = 1;
    let mut overlaps = false;
    for i in 0..data.len() - 1 {
        let first = &data[i];
        let second = &data[i + 1];
        if second.histograms.is_empty() {
            continue;
        }
        merged_size += second.histograms.len();
        remaining += 1;
        if first.histograms[first.histograms.len() - 1].t >= second.histograms[0].t {
            overlaps = true;
        }
    }

    if remaining == 1 {
        return Ok((std::mem::take(&mut data[0].histograms), None));
    }

    let mut output = get_hpoint_slice(merged_size, tracker)?;
    if !overlaps {
        for d in data.iter_mut().take(remaining) {
            output.append(&mut d.histograms);
        }
        return Ok((output, None));
    }

    let mut active = remaining;
    loop {
        if active == 1 {
            for d in data.iter_mut().take(remaining) {
                output.append(&mut d.histograms);
            }
            return Ok((output, None));
        }
        let mut next_t = i64::MAX;
        let mut source = usize::MAX;
        for (idx, d) in data.iter().take(remaining).enumerate() {
            let Some(point) = d.histograms.first() else {
                continue;
            };
            if point.t == next_t {
                let conflict = MergeConflict {
                    first_conflicting_series_index: indices[source],
                    second_conflicting_series_index: indices[idx] as isize,
                    description: "duplicate series".to_string(),
                    timestamp: next_t,
                };
                return Ok((Vec::new(), Some(conflict)));
            }
            if point.t < next_t {
                next_t = point.t;
                source = idx;
            }
        }
        if source == usize::MAX {
            return Ok((output, None));
        }
        let point = data[source].histograms.remove(0);
        output.push(point);
        if data[source].histograms.is_empty() {
            active -= 1;
        }
    }
}

fn compare_first_float(
    a: &InstantVectorSeriesData,
    b: &InstantVectorSeriesData,
    _: &[InstantVectorSeriesData],
    _: &[usize],
) -> Ordering {
    match (a.floats.first(), b.floats.first()) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(a), Some(b)) => a.t.cmp(&b.t),
    }
}

fn compare_first_histogram(
    a: &InstantVectorSeriesData,
    b: &InstantVectorSeriesData,
    _: &[InstantVectorSeriesData],
    _: &[usize],
) -> Ordering {
    match (a.histograms.first(), b.histograms.first()) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(a), Some(b)) => a.t.cmp(&b.t),
    }
}

fn reorder(data: &mut [InstantVectorSeriesData], indices: &mut [usize], order: &[usize]) {
    let mut old_data: Vec<_> = data.iter_mut().map(std::mem::take).collect();
    let old_indices = indices.to_vec();
    for (new_idx, old_idx) in order.iter().copied().enumerate() {
        data[new_idx] = std::mem::take(&mut old_data[old_idx]);
        indices[new_idx] = old_indices[old_idx];
    }
}
