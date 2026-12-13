//! Generic slice helpers and string-slice merging.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/util/slice_operations.go
//! - github.com/grafana/mimir/pkg/util/merger.go

pub fn remove_slice_indexes<T: Clone>(data: &[T], indexes: &[isize]) -> Vec<T> {
    remove_slice_indexes_with_stats(data, indexes).0
}

/// Returns (data, removed element count, removed range count).
pub fn remove_slice_indexes_with_stats<T: Clone>(
    data: &[T],
    indexes: &[isize],
) -> (Vec<T>, usize, usize) {
    let mut data = data.to_vec();
    let mut range_start: isize = -1;
    let mut range_end: isize = -1;
    let mut range_count = 0usize;
    let mut removed = 0usize;

    for &index in indexes {
        if index < 0 || index >= data.len() as isize + removed as isize {
            continue;
        }
        if range_end >= 0 && index <= range_end {
            continue;
        }
        if range_start < 0 {
            range_start = index;
            range_end = index;
            continue;
        }
        if range_end + 1 == index {
            range_end = index;
            continue;
        }
        range_count += 1;
        let start = (range_start - removed as isize) as usize;
        let end = (range_end + 1 - removed as isize) as usize;
        data.drain(start..end);
        removed += (range_end - range_start + 1) as usize;
        range_start = index;
        range_end = index;
    }
    if range_start >= 0 {
        range_count += 1;
        let start = (range_start - removed as isize) as usize;
        let end = (range_end + 1 - removed as isize) as usize;
        data.drain(start..end);
        removed += (range_end - range_start + 1) as usize;
    }
    (data, removed, range_count)
}

/// Merges sorted string slices, removing duplicates.
pub fn merge_slices(inputs: &[&[String]]) -> Option<Vec<String>> {
    if inputs.is_empty() {
        return None;
    }
    if inputs.len() == 1 {
        return Some(inputs[0].to_vec());
    }
    let mid = inputs.len() / 2;
    let left = merge_slices(&inputs[..mid]).unwrap_or_default();
    let right = merge_slices(&inputs[mid..]).unwrap_or_default();
    Some(merge_two_string_slices(&left, &right))
}

fn merge_two_string_slices(a: &[String], b: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(a.len().max(b.len()) * 10 / 9);
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Equal => {
                out.push(a[i].clone());
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => {
                out.push(a[i].clone());
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(b[j].clone());
                j += 1;
            }
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}
