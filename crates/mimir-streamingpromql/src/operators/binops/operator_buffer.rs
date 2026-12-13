//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/operator_buffer.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::data::InstantVectorSeriesData;
use crate::types::operator::{Error, InstantVectorOperator};
use crate::types::pool::{put_bool_slice, put_fpoint_slice, put_hpoint_slice};

pub struct InstantVectorOperatorBuffer {
    source: Box<dyn InstantVectorOperator>,
    next_index_to_read: usize,
    series_used: Option<Vec<bool>>,
    last_series_index_used: isize,
    tracker: Arc<MemoryConsumptionTracker>,
    buffer: BTreeMap<usize, InstantVectorSeriesData>,
    output: Vec<InstantVectorSeriesData>,
}

impl InstantVectorOperatorBuffer {
    pub fn new(
        source: Box<dyn InstantVectorOperator>,
        series_used: Option<Vec<bool>>,
        last_series_index_used: isize,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            source,
            next_index_to_read: 0,
            series_used,
            last_series_index_used,
            tracker,
            buffer: BTreeMap::new(),
            output: Vec::new(),
        }
    }

    pub fn get_series(
        &mut self,
        series_indices: &[usize],
    ) -> Result<Vec<InstantVectorSeriesData>, Error> {
        if self.output.capacity() < series_indices.len() {
            self.output = Vec::with_capacity(series_indices.len());
        }
        self.output.clear();
        for index in series_indices {
            let data = self.get_single_series(*index)?;
            self.output.push(data);
        }
        if self.next_index_to_read as isize > self.last_series_index_used {
            self.source.finished_reading()?;
        }
        Ok(std::mem::take(&mut self.output))
    }

    fn get_single_series(&mut self, series_index: usize) -> Result<InstantVectorSeriesData, Error> {
        while series_index > self.next_index_to_read {
            let data = self.source.next_series()?;
            let used = self
                .series_used
                .as_ref()
                .is_none_or(|used| used.get(self.next_index_to_read).copied().unwrap_or(false));
            if used {
                self.buffer.insert(self.next_index_to_read, data);
            } else {
                let mut floats = data.floats;
                let mut histograms = data.histograms;
                put_fpoint_slice(&mut floats, &self.tracker);
                put_hpoint_slice(&mut histograms, &self.tracker);
            }
            self.next_index_to_read += 1;
        }

        if series_index == self.next_index_to_read {
            self.next_index_to_read += 1;
            return self.source.next_series();
        }

        Ok(self.buffer.remove(&series_index).unwrap_or_default())
    }

    pub fn finished_reading(&mut self) {
        for (_, data) in std::mem::take(&mut self.buffer) {
            let mut floats = data.floats;
            let mut histograms = data.histograms;
            put_fpoint_slice(&mut floats, &self.tracker);
            put_hpoint_slice(&mut histograms, &self.tracker);
        }
        self.output.clear();
        if let Some(mut used) = self.series_used.take() {
            put_bool_slice(&mut used, &self.tracker);
        }
    }

    pub fn source_mut(&mut self) -> &mut dyn InstantVectorOperator {
        self.source.as_mut()
    }

    pub fn into_source(self) -> Box<dyn InstantVectorOperator> {
        self.source
    }
}

pub fn put_instant_vector_series_data(
    data: InstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
) {
    let mut floats = data.floats;
    let mut histograms = data.histograms;
    put_fpoint_slice(&mut floats, tracker);
    put_hpoint_slice(&mut histograms, tracker);
}
