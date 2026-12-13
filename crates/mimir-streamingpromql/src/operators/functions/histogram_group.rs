//! Shared grouping used by histogram_quantile/fraction/quantiles.
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/histogram_function.go.

use std::collections::HashMap;

use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};

use crate::types::annotations::{Annotations, Error};
use crate::types::data::{HPoint, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::InstantVectorOperator;
use crate::types::pool::{get_fpoint_slice, put_fpoint_slice, put_hpoint_slice};
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use std::sync::Arc;

pub enum OutputInput<'a> {
    Classic(&'a mut Buckets),
    Native(&'a mimir_tsdb::chunkenc::FloatHistogram),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bucket {
    pub upper_bound: f64,
    pub count: f64,
}

pub type Buckets = Vec<Bucket>;

#[derive(Clone, Debug, Default)]
pub struct BucketGroup {
    pub point_buckets: Vec<Option<Buckets>>,
    pub native_histograms: Option<Vec<HPoint>>,
    pub remaining_series_count: usize,
    pub last_input_series_idx: usize,
    pub is_classic_histogram_group: bool,
}

#[derive(Clone, Debug)]
pub struct GroupWithLabels {
    pub labels: Labels,
    pub group: usize,
}

pub struct HistogramGrouper {
    pub inner: Box<dyn InstantVectorOperator>,
    pub current_inner_series_index: usize,
    pub memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    pub time_range: QueryTimeRange,
    pub enable_delayed_name_removal: bool,
    pub annotations: Annotations,
    pub inner_series_metric_names: Vec<String>,
    pub series_group_pairs: Vec<SeriesGroupPair>,
    pub groups: Vec<BucketGroup>,
    pub group_order: Vec<usize>,
    pub next_group_idx: usize,
    series_group_pairs_tracked_bytes: u64,
}

#[derive(Clone, Debug, Default)]
pub struct SeriesGroupPair {
    pub bucket_value: String,
    pub classic_histogram_group: usize,
    pub native_histogram_group: usize,
}

impl HistogramGrouper {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
        enable_delayed_name_removal: bool,
    ) -> Self {
        Self {
            inner,
            current_inner_series_index: 0,
            memory_consumption_tracker,
            time_range,
            enable_delayed_name_removal,
            annotations: Annotations::new(),
            inner_series_metric_names: Vec::new(),
            series_group_pairs: Vec::new(),
            groups: Vec::new(),
            group_order: Vec::new(),
            next_group_idx: 0,
            series_group_pairs_tracked_bytes: 0,
        }
    }

    pub fn metric_name_for_series(&self, index: usize) -> String {
        if self.enable_delayed_name_removal {
            self.inner_series_metric_names
                .get(index)
                .cloned()
                .unwrap_or_default()
        } else {
            String::new()
        }
    }

    pub fn build_groups(
        &mut self,
        inner_series: &[SeriesMetadata],
    ) -> Result<Vec<GroupWithLabels>, Error> {
        let mut groups_map: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut groups: Vec<GroupWithLabels> = Vec::new();
        self.release_series_group_pairs();
        self.series_group_pairs = vec![SeriesGroupPair::default(); inner_series.len()];
        let bytes =
            (self.series_group_pairs.capacity() * std::mem::size_of::<SeriesGroupPair>()) as u64;
        self.memory_consumption_tracker
            .increase_memory_consumption_by_source(
                bytes,
                mimir_proto::client::streaming::MemoryConsumptionSource::SeriesGroupPairSlices,
            )?;
        self.series_group_pairs_tracked_bytes = bytes;
        let mut builder = LabelsBuilder::new(Labels::empty());
        let mut buf = Vec::new();
        for (inner_idx, series) in inner_series.iter().enumerate() {
            self.inner_series_metric_names
                .push(series.labels.get(METRIC_NAME).to_string());
            let le = series.labels.get("le").to_string();
            self.series_group_pairs[inner_idx].bucket_value = le;
            series.labels.bytes(&mut buf);
            let native_idx = if let Some(&idx) = groups_map.get(&buf) {
                idx
            } else {
                let idx = groups.len();
                groups_map.insert(buf.clone(), idx);
                groups.push(GroupWithLabels {
                    labels: series.labels.clone(),
                    group: idx,
                });
                idx
            };
            let native_group = groups[native_idx].group;
            let group = &mut self.groups_get_or_insert(native_group);
            group.last_input_series_idx = inner_idx;
            group.remaining_series_count += 1;
            self.series_group_pairs[inner_idx].native_histogram_group = native_group;

            series.labels.bytes_without_labels(&mut buf, &["le"]);
            let classic_idx = if let Some(&idx) = groups_map.get(&buf) {
                idx
            } else {
                builder.reset(series.labels.clone());
                builder.del(&["le"]);
                let idx = groups.len();
                groups_map.insert(buf.clone(), idx);
                groups.push(GroupWithLabels {
                    labels: builder.labels(),
                    group: idx,
                });
                idx
            };
            let classic_group = groups[classic_idx].group;
            let is_new = self.groups.len() <= classic_group;
            let group = self.groups_get_or_insert(classic_group);
            if is_new {
                group.is_classic_histogram_group = true;
            }
            group.last_input_series_idx = inner_idx;
            group.remaining_series_count += 1;
            self.series_group_pairs[inner_idx].classic_histogram_group = classic_group;
        }
        Ok(groups)
    }

    fn release_series_group_pairs(&mut self) {
        if self.series_group_pairs_tracked_bytes > 0 {
            self.memory_consumption_tracker
                .decrease_memory_consumption_by_source(
                    self.series_group_pairs_tracked_bytes,
                    mimir_proto::client::streaming::MemoryConsumptionSource::SeriesGroupPairSlices,
                );
            self.series_group_pairs_tracked_bytes = 0;
        }
        self.series_group_pairs.clear();
    }

    fn groups_get_or_insert(&mut self, idx: usize) -> &mut BucketGroup {
        while self.groups.len() <= idx {
            self.groups.push(BucketGroup::default());
        }
        &mut self.groups[idx]
    }

    pub fn accumulate_until_group_complete(&mut self, group_idx: usize) -> Result<(), Error> {
        while self.groups[group_idx].remaining_series_count > 0 {
            let series = match self.inner.next_series() {
                Ok(series) => series,
                Err(err) if err.is_eos() => {
                    return Err("exhausted series before all groups were completed".into());
                }
                Err(err) => return Err(err),
            };
            let pair = self.series_group_pairs[self.current_inner_series_index].clone();
            self.save_native_histograms(series.histograms, pair.native_histogram_group)?;
            self.save_floats(
                series.floats,
                &pair.bucket_value,
                pair.classic_histogram_group,
            )?;
            self.current_inner_series_index += 1;
        }
        Ok(())
    }

    fn save_floats(
        &mut self,
        floats: Vec<crate::types::data::FPoint>,
        le: &str,
        group_idx: usize,
    ) -> Result<(), Error> {
        self.groups[group_idx].remaining_series_count = self.groups[group_idx]
            .remaining_series_count
            .saturating_sub(1);
        if floats.is_empty() {
            return Ok(());
        }
        let upper_bound = le.parse::<f64>();
        let Ok(upper_bound) = upper_bound else {
            let metric = self.metric_name_for_series(self.groups[group_idx].last_input_series_idx);
            let pos = self.inner.expression_position();
            self.annotations
                .add(crate::types::annotations::new_bad_bucket_label_warning(
                    &metric, le, pos,
                ));
            return Ok(());
        };
        if upper_bound.is_nan() {
            let metric = self.metric_name_for_series(self.groups[group_idx].last_input_series_idx);
            let pos = self.inner.expression_position();
            self.annotations
                .add(crate::types::annotations::new_bad_bucket_label_warning(
                    &metric, le, pos,
                ));
            return Ok(());
        }
        if self.groups[group_idx].point_buckets.is_empty() {
            self.groups[group_idx].point_buckets = vec![None; self.time_range.step_count];
        }
        for p in floats {
            let point_idx = self.time_range.point_index(p.t);
            if point_idx < 0 || point_idx as usize >= self.time_range.step_count {
                continue;
            }
            let point_idx = point_idx as usize;
            let bucket = Bucket {
                upper_bound,
                count: p.f,
            };
            self.groups[group_idx].point_buckets[point_idx]
                .get_or_insert_with(Vec::new)
                .push(bucket);
        }
        Ok(())
    }

    fn save_native_histograms(
        &mut self,
        histograms: Vec<HPoint>,
        group_idx: usize,
    ) -> Result<(), Error> {
        self.groups[group_idx].remaining_series_count = self.groups[group_idx]
            .remaining_series_count
            .saturating_sub(1);
        if histograms.is_empty() {
            return Ok(());
        }
        if self.groups[group_idx].native_histograms.is_some() {
            return Err("we should never see more than one native histogram per group".into());
        }
        self.groups[group_idx].native_histograms = Some(histograms);
        Ok(())
    }

    pub fn append_output_point(
        &self,
        mut floats: Vec<crate::types::data::FPoint>,
        point_idx: usize,
        value: f64,
    ) -> Result<Vec<crate::types::data::FPoint>, Error> {
        if floats.is_empty() {
            floats = get_fpoint_slice(
                self.time_range.step_count - point_idx,
                &self.memory_consumption_tracker,
            )?;
        }
        floats.push(crate::types::data::FPoint::new(
            self.time_range.index_time(point_idx as i64),
            value,
        ));
        Ok(floats)
    }

    pub fn compute_output_points(
        &mut self,
        group_idx: usize,
        mut compute: impl FnMut(usize, OutputInput<'_>) -> Result<(f64, bool), Error>,
    ) -> Result<Vec<crate::types::data::FPoint>, Error> {
        let mut annotations = std::mem::take(&mut self.annotations);
        let mut float_points = Vec::new();
        let mut histogram_index = 0usize;
        for point_idx in 0..self.time_range.step_count {
            let group = &self.groups[group_idx];
            let mut this_point_buckets = group
                .point_buckets
                .get(point_idx)
                .and_then(|b| b.as_ref())
                .cloned();
            let mut current_histogram = None;
            if let Some(native) = &group.native_histograms {
                if let Some(next) = native.get(histogram_index) {
                    if self.time_range.point_index(next.t) == point_idx as i64 {
                        current_histogram = next.h.clone();
                        histogram_index += 1;
                    }
                }
            }
            let last_input_series_idx = group.last_input_series_idx;
            let pos = self.inner.expression_position();
            if this_point_buckets.is_some() && current_histogram.is_some() {
                let metric = self.metric_name_for_series(last_input_series_idx);
                annotations.add(
                    crate::types::annotations::new_mixed_classic_native_histograms_warning(
                        &metric, pos,
                    ),
                );
                continue;
            }
            let result = if let Some(buckets) = &mut this_point_buckets {
                compute(point_idx, OutputInput::Classic(buckets))?
            } else if let Some(h) = current_histogram.as_deref() {
                compute(point_idx, OutputInput::Native(h))?
            } else {
                continue;
            };
            if !result.1 {
                continue;
            }
            float_points = self.append_output_point(float_points, point_idx, result.0)?;
        }
        self.annotations = annotations;
        Ok(float_points)
    }

    pub fn release_group(&mut self, group_idx: usize) {
        if let Some(group) = self.groups.get_mut(group_idx) {
            if let Some(h) = &mut group.native_histograms {
                put_hpoint_slice(h, &self.memory_consumption_tracker);
            }
            group.point_buckets.clear();
            *group = BucketGroup::default();
        }
    }

    pub fn release_all(&mut self) {
        for i in 0..self.groups.len() {
            if let Some(group) = self.groups.get_mut(i) {
                if let Some(h) = &mut group.native_histograms {
                    put_hpoint_slice(h, &self.memory_consumption_tracker);
                }
                group.point_buckets.clear();
            }
        }
        self.groups.clear();
        self.release_series_group_pairs();
        self.group_order.clear();
        self.current_inner_series_index = 0;
        self.next_group_idx = 0;
    }
}

pub fn sort_groups(groups: &mut [GroupWithLabels], bucket_groups: &[BucketGroup]) {
    groups.sort_by(|a, b| {
        let ga = &bucket_groups[a.group];
        let gb = &bucket_groups[b.group];
        if ga.last_input_series_idx != gb.last_input_series_idx {
            ga.last_input_series_idx.cmp(&gb.last_input_series_idx)
        } else if ga.is_classic_histogram_group && !gb.is_classic_histogram_group {
            std::cmp::Ordering::Less
        } else if !ga.is_classic_histogram_group && gb.is_classic_histogram_group {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    });
}

pub fn put_floats(
    points: &mut Vec<crate::types::data::FPoint>,
    tracker: &MemoryConsumptionTracker,
) {
    put_fpoint_slice(points, tracker);
}

#[allow(dead_code)]
fn _unused(_: InstantVectorSeriesData) {}
