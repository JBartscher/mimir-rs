//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/limitklimitratio/operator.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;

use super::step_arguments::{LimitArgument, LimitKArgument, LimitRatioArgument};
use crate::operators::aggregations::common::group_labels_bytes_func;
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{
    InstantVectorOperator, Operator as OperatorTrait, PrepareParams, ScalarOperator, SeriesOperator,
};
use crate::types::pool::{put_fpoint_slice, put_hpoint_slice};

trait GroupLimiter: Send {
    fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker);
    fn increase_series_count(&mut self);
    fn init_series(&mut self, series_index: usize, metadata: &SeriesMetadata);
    fn limit_series_data(
        &mut self,
        series_index: usize,
        data: InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<InstantVectorSeriesData, Error>;
}

struct GroupLimiterRatio {
    series_ref_count: usize,
    ratios: Vec<f64>,
    series_hash_map: BTreeMap<usize, f64>,
}

impl GroupLimiterRatio {
    fn allow(&self, step: usize, offset: f64) -> bool {
        let ratio = self.ratios[step];
        (ratio >= 0.0 && offset < ratio) || (ratio < 0.0 && offset >= 1.0 + ratio)
    }
}

impl GroupLimiter for GroupLimiterRatio {
    fn close(&mut self, _: &mimir_proto::client::streaming::MemoryConsumptionTracker) {}

    fn increase_series_count(&mut self) {
        self.series_ref_count += 1;
    }

    fn init_series(&mut self, series_index: usize, metadata: &SeriesMetadata) {
        let hash = metadata.labels.hash();
        self.series_hash_map
            .insert(series_index, hash as f64 / u64::MAX as f64);
    }

    fn limit_series_data(
        &mut self,
        series_index: usize,
        mut data: InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        _: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<InstantVectorSeriesData, Error> {
        let offset = self
            .series_hash_map
            .get(&series_index)
            .copied()
            .unwrap_or(0.0);
        data.histograms.retain(|point| {
            let step = time_range.point_index(point.t) as usize;
            self.allow(step, offset)
        });
        data.floats.retain(|point| {
            let step = time_range.point_index(point.t) as usize;
            self.allow(step, offset)
        });
        Ok(data)
    }
}

struct StepCounter {
    series_included_at_step: Vec<i64>,
}

impl StepCounter {
    fn new(step_count: usize) -> Self {
        Self {
            series_included_at_step: vec![0; step_count],
        }
    }

    fn inc(&mut self, step: usize) -> i64 {
        self.series_included_at_step[step] += 1;
        self.series_included_at_step[step]
    }

    fn count(&self, step: usize) -> i64 {
        self.series_included_at_step[step]
    }
}

struct GroupLimiterK {
    series_ref_count: usize,
    step_counter: StepCounter,
    steps_filled: usize,
    step_count: usize,
    k: Vec<i64>,
}

impl GroupLimiterK {
    fn accumulate_sample_at_step(&mut self, step: usize) -> bool {
        if self.step_counter.count(step) == self.k[step] {
            return false;
        }
        let count = self.step_counter.inc(step);
        if count == self.k[step] {
            self.steps_filled += 1;
        }
        true
    }
}

impl GroupLimiter for GroupLimiterK {
    fn close(&mut self, _: &mimir_proto::client::streaming::MemoryConsumptionTracker) {
        self.step_counter.series_included_at_step.clear();
        self.k.clear();
    }

    fn increase_series_count(&mut self) {
        self.series_ref_count += 1;
    }

    fn init_series(&mut self, _: usize, _: &SeriesMetadata) {}

    fn limit_series_data(
        &mut self,
        _: usize,
        mut data: InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<InstantVectorSeriesData, Error> {
        self.series_ref_count = self.series_ref_count.saturating_sub(1);
        if self.steps_filled == self.step_count {
            let mut floats = data.floats;
            let mut histograms = data.histograms;
            put_fpoint_slice(&mut floats, tracker);
            put_hpoint_slice(&mut histograms, tracker);
            return Ok(InstantVectorSeriesData::default());
        }
        data.histograms.retain(|point| {
            let step = time_range.point_index(point.t) as usize;
            self.accumulate_sample_at_step(step)
        });
        data.floats.retain(|point| {
            let step = time_range.point_index(point.t) as usize;
            self.accumulate_sample_at_step(step)
        });
        Ok(data)
    }
}

pub struct Operator {
    inner: Box<dyn InstantVectorOperator>,
    param: Box<dyn ScalarOperator>,
    time_range: QueryTimeRange,
    grouping: Vec<String>,
    without: bool,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    expression_position: PositionRange,
    next_series_index: usize,
    is_ratio: bool,
    series_to_groups: Vec<Option<usize>>,
    groups: Vec<Box<dyn GroupLimiter>>,
    limit_argument: Option<Box<dyn LimitArgument>>,
    k: Vec<i64>,
    ratios: Vec<f64>,
}

impl Operator {
    #[allow(clippy::too_many_arguments)]
    fn new(
        inner: Box<dyn InstantVectorOperator>,
        param: Box<dyn ScalarOperator>,
        time_range: QueryTimeRange,
        mut grouping: Vec<String>,
        without: bool,
        is_ratio: bool,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        if without {
            grouping.push(mimir_tsdb::labels::METRIC_NAME.to_string());
        }
        grouping.sort();
        Self {
            inner,
            param,
            time_range,
            grouping,
            without,
            tracker,
            expression_position,
            next_series_index: 0,
            is_ratio,
            series_to_groups: Vec::new(),
            groups: Vec::new(),
            limit_argument: None,
            k: Vec::new(),
            ratios: Vec::new(),
        }
    }

    pub fn new_limitk(
        inner: Box<dyn InstantVectorOperator>,
        param: Box<dyn ScalarOperator>,
        time_range: QueryTimeRange,
        grouping: Vec<String>,
        without: bool,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self::new(
            inner,
            param,
            time_range,
            grouping,
            without,
            false,
            tracker,
            expression_position,
        )
    }

    pub fn new_limit_ratio(
        inner: Box<dyn InstantVectorOperator>,
        param: Box<dyn ScalarOperator>,
        time_range: QueryTimeRange,
        grouping: Vec<String>,
        without: bool,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self::new(
            inner,
            param,
            time_range,
            grouping,
            without,
            true,
            tracker,
            expression_position,
        )
    }

    fn init_param(&mut self) -> Result<bool, Error> {
        if self.is_ratio {
            let (argument, zeros) = LimitRatioArgument::new(
                self.param.as_mut(),
                self.time_range.step_count,
                &self.tracker,
            )?;
            self.ratios = argument.ratios.clone();
            self.limit_argument = Some(Box::new(argument));
            return Ok(zeros < self.time_range.step_count);
        }
        let (argument, zeros) = LimitKArgument::new(
            self.param.as_mut(),
            self.time_range.step_count,
            &self.tracker,
        )?;
        self.k = argument.k.clone();
        self.limit_argument = Some(Box::new(argument));
        Ok(zeros < self.time_range.step_count)
    }

    fn new_group(&self) -> Box<dyn GroupLimiter> {
        if self.is_ratio {
            Box::new(GroupLimiterRatio {
                series_ref_count: 0,
                ratios: self.ratios.clone(),
                series_hash_map: BTreeMap::new(),
            })
        } else {
            Box::new(GroupLimiterK {
                series_ref_count: 0,
                step_counter: StepCounter::new(self.time_range.step_count),
                steps_filled: self.k.iter().filter(|k| **k == 0).count(),
                step_count: self.time_range.step_count,
                k: self.k.clone(),
            })
        }
    }
}

impl OperatorTrait for Operator {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.inner.close();
        self.param.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker.clone())?;
        self.param.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()?;
        self.param.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        if let Some(argument) = self.limit_argument.as_mut() {
            argument.close(&self.tracker);
        }
        for group in &mut self.groups {
            group.close(&self.tracker);
        }
        self.series_to_groups.clear();
        self.inner.finished_reading()?;
        self.param.finished_reading()
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, mut annotations) = self.inner.finalize()?;
        let (param_stats, param_annotations) = self.param.finalize()?;
        stats.add(&param_stats)?;
        annotations.merge(&param_annotations);
        if let Some(argument) = &self.limit_argument {
            annotations.merge(argument.annotations());
        }
        Ok((stats, annotations))
    }
}

impl SeriesOperator for Operator {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if !self.init_param()? {
            return Ok(Vec::new());
        }
        let inner = self.inner.series_metadata(matchers, self.tracker.clone())?;
        let group_key = group_labels_bytes_func(&self.grouping, self.without);
        let mut groups: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        self.series_to_groups = Vec::with_capacity(inner.len());
        for metadata in &inner {
            let key = group_key(&metadata.labels);
            let group_idx = *groups.entry(key).or_insert_with(|| {
                self.groups.push(self.new_group());
                self.groups.len() - 1
            });
            self.groups[group_idx].increase_series_count();
            self.series_to_groups.push(Some(group_idx));
        }
        for (idx, group) in self.series_to_groups.iter().enumerate() {
            if let Some(group_idx) = group {
                if let Some(group) = self.groups.get_mut(*group_idx) {
                    group.init_series(idx, &inner[idx]);
                }
            }
        }
        Ok(inner)
    }
}

impl InstantVectorOperator for Operator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.next_series_index >= self.series_to_groups.len() {
            return Err(Error::Eos);
        }
        let group_idx = self.series_to_groups[self.next_series_index].take();
        let series_index = self.next_series_index;
        self.next_series_index += 1;
        let data = self.inner.next_series()?;
        let Some(group_idx) = group_idx else {
            return Ok(data);
        };
        let result = self.groups[group_idx].limit_series_data(
            series_index,
            data,
            &self.time_range,
            &self.tracker,
        )?;
        if result.floats.is_empty() && result.histograms.is_empty() {
            let mut floats = result.floats;
            let mut histograms = result.histograms;
            put_fpoint_slice(&mut floats, &self.tracker);
            put_hpoint_slice(&mut histograms, &self.tracker);
            return Ok(InstantVectorSeriesData::default());
        }
        Ok(result)
    }
}
