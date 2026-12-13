//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/binops/and_unless_binary_operation.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_promql::VectorMatching;

use super::binary_operation::{
    build_matchers, filter_series, vector_matching_group_key_func, Hints,
};
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{
    append_series_metadata, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata,
};
use crate::types::operator::{InstantVectorOperator, Operator, PrepareParams, SeriesOperator};
use crate::types::pool::{
    get_bool_slice, get_series_metadata_slice, put_bool_slice, put_fpoint_slice, put_hpoint_slice,
    put_series_metadata_slice,
};

#[derive(Default)]
struct AndGroup {
    left_series_count: usize,
    last_right_series_index: isize,
    right_sample_presence: Vec<bool>,
}

impl AndGroup {
    fn finished_reading(
        &mut self,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) {
        let mut presence = std::mem::take(&mut self.right_sample_presence);
        if presence.capacity() > 0 {
            put_bool_slice(&mut presence, tracker);
        }
    }
}

pub struct AndUnlessBinaryOperation {
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    vector_matching: VectorMatching,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    is_unless: bool,
    time_range: QueryTimeRange,
    expression_position: PositionRange,
    hints: Option<Hints>,
    left_series_groups: Vec<Option<usize>>,
    right_series_groups: Vec<Option<usize>>,
    groups: Vec<AndGroup>,
    next_right_series_index: usize,
    last_right_series_index_to_read: isize,
    next_left_series_index: usize,
    last_left_series_index_to_read: isize,
}

impl AndUnlessBinaryOperation {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: Box<dyn InstantVectorOperator>,
        right: Box<dyn InstantVectorOperator>,
        vector_matching: VectorMatching,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        is_unless: bool,
        time_range: QueryTimeRange,
        expression_position: PositionRange,
        hints: Option<Hints>,
    ) -> Self {
        Self {
            left,
            right,
            vector_matching,
            tracker,
            is_unless,
            time_range,
            expression_position,
            hints,
            left_series_groups: Vec::new(),
            right_series_groups: Vec::new(),
            groups: Vec::new(),
            next_right_series_index: 0,
            last_right_series_index_to_read: -1,
            next_left_series_index: 0,
            last_left_series_index_to_read: -1,
        }
    }

    fn compute_series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut left = self.left.series_metadata(matchers, self.tracker.clone())?;
        if left.is_empty() {
            put_series_metadata_slice(&mut left, &self.tracker);
            return Ok(Vec::new());
        }
        let rhs_matchers = build_matchers(&left, self.hints.as_ref());
        let mut right = self
            .right
            .series_metadata(&rhs_matchers, self.tracker.clone())?;
        if right.is_empty() && !self.is_unless {
            put_series_metadata_slice(&mut left, &self.tracker);
            put_series_metadata_slice(&mut right, &self.tracker);
            return Ok(Vec::new());
        }

        let mut group_map: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        let group_key = vector_matching_group_key_func(&self.vector_matching);
        self.groups.clear();
        self.left_series_groups.clear();
        self.left_series_groups.reserve(left.len());
        for metadata in &left {
            let key = group_key(&metadata.labels);
            let idx = *group_map.entry(key).or_insert_with(|| {
                self.groups.push(AndGroup {
                    last_right_series_index: -1,
                    ..AndGroup::default()
                });
                self.groups.len() - 1
            });
            self.groups[idx].left_series_count += 1;
            self.left_series_groups.push(Some(idx));
        }

        self.right_series_groups.clear();
        self.right_series_groups.reserve(right.len());
        for (idx, metadata) in right.iter().enumerate() {
            let key = group_key(&metadata.labels);
            let group = group_map.get(&key).copied();
            if let Some(group) = group {
                self.groups[group].last_right_series_index = idx as isize;
                self.last_right_series_index_to_read = idx as isize;
            }
            self.right_series_groups.push(group);
        }

        if self.is_unless {
            self.compute_unless_metadata(left, right)
        } else {
            self.compute_and_metadata(left, right)
        }
    }

    fn compute_and_metadata(
        &mut self,
        mut left: Vec<SeriesMetadata>,
        mut right: Vec<SeriesMetadata>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut next = 0;
        for series_idx in 0..self.left_series_groups.len() {
            let group = self.left_series_groups[series_idx];
            if group.is_some_and(|idx| self.groups[idx].last_right_series_index == -1) {
                self.left_series_groups[series_idx] = None;
            } else {
                left.swap(series_idx, next);
                self.last_left_series_index_to_read = series_idx as isize;
                next += 1;
            }
        }
        for metadata in &left[next..] {
            self.tracker.decrease_memory_consumption_by_source(
                metadata.labels.byte_size(),
                mimir_proto::client::streaming::MemoryConsumptionSource::Labels,
            );
        }
        left.truncate(next);
        put_series_metadata_slice(&mut right, &self.tracker);
        Ok(left)
    }

    fn compute_unless_metadata(
        &mut self,
        mut left: Vec<SeriesMetadata>,
        mut right: Vec<SeriesMetadata>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        for group in &mut self.left_series_groups {
            if group.is_some_and(|idx| self.groups[idx].last_right_series_index == -1) {
                *group = None;
            }
        }
        self.last_left_series_index_to_read = left.len() as isize - 1;
        let mut out = get_series_metadata_slice(left.len(), &self.tracker)?;
        let result = append_series_metadata(&mut out, &left, &self.tracker);
        put_series_metadata_slice(&mut left, &self.tracker);
        put_series_metadata_slice(&mut right, &self.tracker);
        result?;
        Ok(out)
    }

    fn compute_next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        loop {
            if self.left_series_groups.is_empty() {
                return Err(Error::Eos);
            }
            let this_group = self.left_series_groups.remove(0);
            self.next_left_series_index += 1;
            let Some(group_idx) = this_group else {
                let data = self.left.next_series()?;
                if self.is_unless {
                    return Ok(data);
                }
                let mut floats = data.floats;
                let mut histograms = data.histograms;
                put_fpoint_slice(&mut floats, &self.tracker);
                put_hpoint_slice(&mut histograms, &self.tracker);
                continue;
            };

            self.read_right_side_until_group_complete(group_idx)?;
            let original = self.left.next_series()?;
            let filtered = filter_series(
                original,
                &self.groups[group_idx].right_sample_presence,
                !self.is_unless,
                &self.tracker,
                &self.time_range,
            );
            self.groups[group_idx].left_series_count -= 1;
            if self.groups[group_idx].left_series_count == 0 {
                self.groups[group_idx].finished_reading(&self.tracker);
            }
            return Ok(filtered);
        }
    }

    fn read_right_side_until_group_complete(&mut self, group_idx: usize) -> Result<(), Error> {
        while (self.next_right_series_index as isize)
            <= self.groups[group_idx].last_right_series_index
        {
            let right_group = self.right_series_groups.first().copied().flatten();
            if !self.right_series_groups.is_empty() {
                self.right_series_groups.remove(0);
            }
            let data = self.right.next_series()?;
            if let Some(right_group) = right_group {
                self.accumulate_right_presence(right_group, &data)?;
            }
            let mut floats = data.floats;
            let mut histograms = data.histograms;
            put_fpoint_slice(&mut floats, &self.tracker);
            put_hpoint_slice(&mut histograms, &self.tracker);
            self.next_right_series_index += 1;
        }
        if self.next_right_series_index as isize > self.last_right_series_index_to_read {
            self.right.finished_reading()?;
        }
        Ok(())
    }

    fn accumulate_right_presence(
        &mut self,
        group: usize,
        data: &InstantVectorSeriesData,
    ) -> Result<(), Error> {
        if self.groups[group].right_sample_presence.is_empty() {
            let mut presence = get_bool_slice(self.time_range.step_count, &self.tracker)?;
            presence.resize(self.time_range.step_count, false);
            self.groups[group].right_sample_presence = presence;
        }
        for p in &data.floats {
            self.groups[group].right_sample_presence[self.time_range.point_index(p.t) as usize] =
                true;
        }
        for p in &data.histograms {
            self.groups[group].right_sample_presence[self.time_range.point_index(p.t) as usize] =
                true;
        }
        Ok(())
    }
}

impl Operator for AndUnlessBinaryOperation {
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

impl SeriesOperator for AndUnlessBinaryOperation {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let series = self.compute_series_metadata(matchers)?;
        if self.last_left_series_index_to_read == -1 {
            self.left.finished_reading()?;
        }
        if self.last_right_series_index_to_read == -1 {
            self.right.finished_reading()?;
        }
        Ok(series)
    }
}

impl InstantVectorOperator for AndUnlessBinaryOperation {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let data = self.compute_next_series()?;
        if self.next_left_series_index as isize > self.last_left_series_index_to_read {
            self.left.finished_reading()?;
        }
        Ok(data)
    }
}
