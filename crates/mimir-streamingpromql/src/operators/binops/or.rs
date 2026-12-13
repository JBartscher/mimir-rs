//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/binops/or_binary_operation.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_promql::VectorMatching;

use super::binary_operation::{filter_series, vector_matching_group_key_func};
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{
    append_series_metadata, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata,
};
use crate::types::operator::{InstantVectorOperator, Operator, PrepareParams, SeriesOperator};
use crate::types::pool::{
    get_bool_slice, get_series_metadata_slice, put_bool_slice, put_series_metadata_slice,
};

#[derive(Default)]
struct OrGroup {
    last_left_series_index: isize,
    right_series_count: usize,
    left_sample_presence: Vec<bool>,
}

impl OrGroup {
    fn finished_reading(
        &mut self,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) {
        let mut presence = std::mem::take(&mut self.left_sample_presence);
        if presence.capacity() > 0 {
            put_bool_slice(&mut presence, tracker);
        }
    }
}

pub struct OrBinaryOperation {
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    vector_matching: VectorMatching,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    time_range: QueryTimeRange,
    expression_position: PositionRange,
    next_series_is_from_left: bool,
    left_series_count: Vec<usize>,
    right_series_count: Vec<usize>,
    left_series_groups: Vec<Option<usize>>,
    right_series_groups: Vec<Option<usize>>,
    groups: Vec<OrGroup>,
}

impl OrBinaryOperation {
    pub fn new(
        left: Box<dyn InstantVectorOperator>,
        right: Box<dyn InstantVectorOperator>,
        vector_matching: VectorMatching,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            left,
            right,
            vector_matching,
            tracker,
            time_range,
            expression_position,
            next_series_is_from_left: false,
            left_series_count: Vec::new(),
            right_series_count: Vec::new(),
            left_series_groups: Vec::new(),
            right_series_groups: Vec::new(),
            groups: Vec::new(),
        }
    }

    fn compute_groups(&mut self, left: &[SeriesMetadata], right: &[SeriesMetadata]) {
        let mut group_map: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        let group_key = vector_matching_group_key_func(&self.vector_matching);
        self.groups.clear();
        self.right_series_groups.clear();
        self.right_series_groups.reserve(right.len());
        for metadata in right {
            let key = group_key(&metadata.labels);
            let idx = *group_map.entry(key).or_insert_with(|| {
                self.groups.push(OrGroup {
                    last_left_series_index: -1,
                    ..OrGroup::default()
                });
                self.groups.len() - 1
            });
            self.groups[idx].right_series_count += 1;
            self.right_series_groups.push(Some(idx));
        }
        self.left_series_groups.clear();
        self.left_series_groups.reserve(left.len());
        for (idx, metadata) in left.iter().enumerate() {
            let key = group_key(&metadata.labels);
            let group = group_map.get(&key).copied();
            if let Some(group) = group {
                self.groups[group].last_left_series_index = idx as isize;
            }
            self.left_series_groups.push(group);
        }
        for group in &mut self.right_series_groups {
            if group.is_some_and(|idx| self.groups[idx].last_left_series_index == -1) {
                *group = None;
            }
        }
    }

    fn compute_series_output_order(
        &mut self,
        mut left: Vec<SeriesMetadata>,
        mut right: Vec<SeriesMetadata>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut next_left = 0usize;
        let mut out = get_series_metadata_slice(left.len() + right.len(), &self.tracker)?;
        let mut result = Ok(());
        for (right_idx, right_group) in self.right_series_groups.iter().copied().enumerate() {
            let mut last_series_from_left = false;
            if let Some(group_idx) = right_group {
                let last_left = self.groups[group_idx].last_left_series_index;
                if last_left >= next_left as isize {
                    let count = last_left as usize - next_left + 1;
                    self.left_series_count.push(count);
                    if let Err(error) = append_series_metadata(
                        &mut out,
                        &left[next_left..=last_left as usize],
                        &self.tracker,
                    ) {
                        result = Err(error.into());
                        break;
                    }
                    next_left += count;
                    if right_idx == 0 {
                        self.next_series_is_from_left = true;
                    }
                    last_series_from_left = true;
                }
            }
            if last_series_from_left || right_idx == 0 {
                self.right_series_count.push(1);
            } else if let Some(last) = self.right_series_count.last_mut() {
                *last += 1;
            }
            if let Err(error) =
                append_series_metadata(&mut out, &right[right_idx..right_idx + 1], &self.tracker)
            {
                result = Err(error.into());
                break;
            }
        }
        if result.is_ok() && next_left < left.len() {
            let count = left.len() - next_left;
            if let Err(error) = append_series_metadata(&mut out, &left[next_left..], &self.tracker)
            {
                result = Err(error.into());
            } else {
                self.left_series_count.push(count);
            }
        }
        put_series_metadata_slice(&mut left, &self.tracker);
        put_series_metadata_slice(&mut right, &self.tracker);
        result.map(|()| out)
    }

    fn next_left_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if let Some(first) = self.left_series_count.first_mut() {
            *first -= 1;
            if *first == 0 {
                self.next_series_is_from_left = false;
                self.left_series_count.remove(0);
            }
        }
        let data = self.left.next_series()?;
        if !self.left_series_groups.is_empty() {
            let group = self.left_series_groups.remove(0);
            if let Some(group) = group {
                self.accumulate_left_presence(group, &data)?;
            }
        }
        if self.left_series_count.is_empty() {
            self.left.finished_reading()?;
        }
        Ok(data)
    }

    fn accumulate_left_presence(
        &mut self,
        group: usize,
        data: &InstantVectorSeriesData,
    ) -> Result<(), Error> {
        if self.groups[group].left_sample_presence.is_empty() {
            let mut presence = get_bool_slice(self.time_range.step_count, &self.tracker)?;
            presence.resize(self.time_range.step_count, false);
            self.groups[group].left_sample_presence = presence;
        }
        for p in &data.floats {
            self.groups[group].left_sample_presence[self.time_range.point_index(p.t) as usize] =
                true;
        }
        for p in &data.histograms {
            self.groups[group].left_sample_presence[self.time_range.point_index(p.t) as usize] =
                true;
        }
        Ok(())
    }

    fn next_right_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if let Some(first) = self.right_series_count.first_mut() {
            *first -= 1;
            if *first == 0 {
                self.next_series_is_from_left = true;
                self.right_series_count.remove(0);
            }
        }
        let data = self.right.next_series()?;
        let mut filtered = data;
        if !self.right_series_groups.is_empty() {
            let group = self.right_series_groups.remove(0);
            if let Some(group_idx) = group {
                filtered = filter_series(
                    filtered,
                    &self.groups[group_idx].left_sample_presence,
                    false,
                    &self.tracker,
                    &self.time_range,
                );
                self.groups[group_idx].right_series_count -= 1;
                if self.groups[group_idx].right_series_count == 0 {
                    self.groups[group_idx].finished_reading(&self.tracker);
                }
            }
        }
        if self.right_series_count.is_empty() {
            self.right.finished_reading()?;
        }
        Ok(filtered)
    }
}

impl Operator for OrBinaryOperation {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.left.close();
        self.right.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.left.prepare(params, tracker.clone())?;
        self.right.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.left.after_prepare()?;
        self.right.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        for group in &mut self.groups {
            group.finished_reading(&self.tracker);
        }
        self.left_series_groups.clear();
        self.right_series_groups.clear();
        let left_result = self.left.finished_reading();
        let right_result = self.right.finished_reading();
        left_result?;
        right_result
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, mut annotations) = self.left.finalize()?;
        let (right_stats, right_annotations) = self.right.finalize()?;
        stats.add(&right_stats)?;
        annotations.merge(&right_annotations);
        Ok((stats, annotations))
    }
}

impl SeriesOperator for OrBinaryOperation {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut left = self.left.series_metadata(matchers, self.tracker.clone())?;
        let mut right = self.right.series_metadata(matchers, self.tracker.clone())?;
        if left.is_empty() && right.is_empty() {
            put_series_metadata_slice(&mut left, &self.tracker);
            put_series_metadata_slice(&mut right, &self.tracker);
            self.left.finished_reading()?;
            self.right.finished_reading()?;
            return Ok(Vec::new());
        }
        if left.is_empty() {
            self.next_series_is_from_left = false;
            self.right_series_count = vec![right.len()];
            put_series_metadata_slice(&mut left, &self.tracker);
            self.left.finished_reading()?;
            return Ok(right);
        }
        if right.is_empty() {
            self.next_series_is_from_left = true;
            self.left_series_count = vec![left.len()];
            put_series_metadata_slice(&mut right, &self.tracker);
            self.right.finished_reading()?;
            return Ok(left);
        }
        self.compute_groups(&left, &right);
        self.compute_series_output_order(left, right)
    }
}

impl InstantVectorOperator for OrBinaryOperation {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.left_series_count.is_empty() && self.right_series_count.is_empty() {
            let left = self.left.finished_reading();
            let right = self.right.finished_reading();
            left?;
            right?;
            return Err(Error::Eos);
        }
        if self.next_series_is_from_left {
            self.next_left_series()
        } else {
            self.next_right_series()
        }
    }
}
