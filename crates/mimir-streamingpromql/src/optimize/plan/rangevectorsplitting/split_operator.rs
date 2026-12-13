//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/operator.go.

use std::collections::HashMap;

pub struct ResultGetter<T> {
    result_buffer: HashMap<usize, Vec<T>>,
    next_series_idx: usize,
    next_series_func: Box<dyn FnMut() -> Result<Vec<T>, String>>,
}

impl<T> ResultGetter<T> {
    pub fn new(next_series_func: impl FnMut() -> Result<Vec<T>, String> + 'static) -> Self {
        Self {
            result_buffer: HashMap::new(),
            next_series_idx: 0,
            next_series_func: Box::new(next_series_func),
        }
    }

    pub fn get_results_at_idx(&mut self, split_series_idx: usize) -> Result<Vec<T>, String> {
        if split_series_idx < self.next_series_idx {
            return self.result_buffer.remove(&split_series_idx).ok_or_else(|| {
                format!("could not find buffered result for index {split_series_idx}")
            });
        }
        while self.next_series_idx < split_series_idx {
            let results = (self.next_series_func)()?;
            self.result_buffer.insert(self.next_series_idx, results);
            self.next_series_idx += 1;
        }
        let results = (self.next_series_func)()?;
        self.next_series_idx += 1;
        Ok(results)
    }
}

pub fn merge_series_metadata(
    splits: &[Vec<crate::types::SeriesMetadata>],
) -> (Vec<crate::types::SeriesMetadata>, Vec<Vec<(usize, usize)>>) {
    let mut merged: Vec<crate::types::SeriesMetadata> = Vec::new();
    let mut mapping: Vec<Vec<(usize, usize)>> = Vec::new();
    let mut indices: HashMap<Vec<u8>, usize> = HashMap::new();
    for (split_idx, split) in splits.iter().enumerate() {
        for (local_idx, series) in split.iter().enumerate() {
            let mut key = Vec::new();
            series.labels.bytes(&mut key);
            let merged_idx = match indices.get(&key).copied() {
                Some(idx) => idx,
                None => {
                    let idx = merged.len();
                    indices.insert(key, idx);
                    merged.push(series.clone());
                    mapping.push(Vec::new());
                    idx
                }
            };
            mapping[merged_idx].push((split_idx, local_idx));
        }
    }
    (merged, mapping)
}
