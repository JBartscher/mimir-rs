//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/aggregation.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_tsdb::labels::METRIC_NAME;

use crate::types::annotations::{Annotation, Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, ScalarData, SeriesMetadata};
use crate::types::functions::EmitAnnotationFunc;
use crate::types::operator::{InstantVectorOperator, Operator, PrepareParams, SeriesOperator};

use super::common::{
    aggregator_not_supported, emit_mixed_floats_histograms, ensure_metric_name_grouping,
    factory_for, group_labels_bytes_func, group_labels_func, AggregationGroup,
    AggregationGroupFactory,
};

struct Group {
    remaining_series_count: usize,
    last_series_index: usize,
    aggregation: Box<dyn AggregationGroup>,
}

pub struct Aggregator {
    pub grouping: Vec<String>,
    pub without: bool,
    pub memory_tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    pub annotations: Annotations,
    pub time_range: QueryTimeRange,
    pub param_data: ScalarData,
    aggregation_group_factory: AggregationGroupFactory,
    inner_expression_position: PositionRange,
    remaining_inner_series_to_group: Vec<usize>,
    next_inner_series_idx: usize,
    groups: Vec<Group>,
    remaining_groups: Vec<usize>,
    next_group_idx: usize,
    current_series_index: usize,
    metric_names: Vec<String>,
    have_emitted_mixed_floats_and_histograms_warning: bool,
}

impl Aggregator {
    pub fn new(
        op: ItemType,
        mut grouping: Vec<String>,
        without: bool,
        memory_tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
        inner_expression_position: PositionRange,
    ) -> Result<Self, Error> {
        let factory = factory_for(op).ok_or_else(|| aggregator_not_supported(op))?;
        ensure_metric_name_grouping(&mut grouping, without);
        Ok(Self {
            grouping,
            without,
            memory_tracker,
            annotations: Annotations::new(),
            time_range,
            param_data: ScalarData::default(),
            aggregation_group_factory: factory,
            inner_expression_position,
            remaining_inner_series_to_group: Vec::new(),
            next_inner_series_idx: 0,
            groups: Vec::new(),
            remaining_groups: Vec::new(),
            next_group_idx: 0,
            current_series_index: 0,
            metric_names: Vec::new(),
            have_emitted_mixed_floats_and_histograms_warning: false,
        })
    }

    pub fn group_labels_bytes_func(&self) -> super::common::SeriesToGroupLabelsBytesFunc {
        group_labels_bytes_func(&self.grouping, self.without)
    }

    pub fn group_labels_func(
        &self,
    ) -> Box<dyn Fn(&mimir_tsdb::labels::Labels) -> mimir_tsdb::labels::Labels> {
        group_labels_func(&self.grouping, self.without)
    }

    pub fn set_param_data(&mut self, data: ScalarData) {
        self.param_data = data;
    }

    pub fn compute_groups(
        &mut self,
        inner_series: &[SeriesMetadata],
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if inner_series.is_empty() {
            return Ok(Vec::new());
        }
        self.metric_names = inner_series
            .iter()
            .map(|series| series.labels.get(METRIC_NAME).to_string())
            .collect();

        let mut groups: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        let group_key = self.group_labels_bytes_func();
        let group_labels = self.group_labels_func();
        self.remaining_inner_series_to_group.clear();
        self.remaining_inner_series_to_group
            .reserve(inner_series.len());

        for (series_idx, series) in inner_series.iter().enumerate() {
            let key = group_key(&series.labels);
            let group_idx = *groups.entry(key).or_insert_with(|| {
                let idx = self.groups.len();
                self.groups.push(Group {
                    remaining_series_count: 0,
                    last_series_index: 0,
                    aggregation: self.aggregation_group_factory.create(),
                });
                idx
            });
            let group = &mut self.groups[group_idx];
            group.remaining_series_count += 1;
            group.last_series_index = series_idx;
            self.remaining_inner_series_to_group.push(group_idx);
            let _ = &group_labels;
        }

        let mut metadata =
            crate::types::pool::get_series_metadata_slice(groups.len(), &self.memory_tracker)?;
        for key in groups.keys() {
            let labels = first_labels_for_key(inner_series, &group_key, key);
            crate::types::data::append_series_metadata(
                &mut metadata,
                &[SeriesMetadata {
                    labels: group_labels(&labels),
                    drop_name: false,
                }],
                &self.memory_tracker,
            )?;
        }
        for series in inner_series {
            if series.drop_name {
                let key = group_key(&series.labels);
                if let Some(position) = groups.keys().position(|k| *k == key) {
                    metadata[position].drop_name = true;
                }
            }
        }

        let mut order: Vec<usize> = (0..self.groups.len()).collect();
        order.sort_by_key(|idx| self.groups[*idx].last_series_index);
        let mut sorted_metadata =
            crate::types::pool::get_series_metadata_slice(metadata.len(), &self.memory_tracker)?;
        self.remaining_groups.clear();
        self.remaining_groups.reserve(order.len());
        for idx in order {
            let position = groups.values().position(|v| *v == idx).unwrap_or(0);
            crate::types::data::append_series_metadata(
                &mut sorted_metadata,
                std::slice::from_ref(&metadata[position]),
                &self.memory_tracker,
            )?;
            self.remaining_groups.push(idx);
        }
        crate::types::pool::put_series_metadata_slice(&mut metadata, &self.memory_tracker);
        Ok(sorted_metadata)
    }

    pub fn accumulate_next_inner_series(
        &mut self,
        data: &mut InstantVectorSeriesData,
        take_ownership: bool,
    ) -> Result<(), Error> {
        let group_idx = self.remaining_inner_series_to_group[self.next_inner_series_idx];
        self.next_inner_series_idx += 1;
        let emit = self.emit_annotation();
        let remaining = self.groups[group_idx].remaining_series_count;
        let result = self.groups[group_idx].aggregation.accumulate_series(
            data,
            &self.time_range,
            &self.memory_tracker,
            &emit,
            remaining,
            take_ownership,
        );
        self.drain_annotations();
        result?;
        if take_ownership {
            let mut floats = std::mem::take(&mut data.floats);
            let mut histograms = std::mem::take(&mut data.histograms);
            crate::types::pool::put_fpoint_slice(&mut floats, &self.memory_tracker);
            crate::types::pool::put_hpoint_slice(&mut histograms, &self.memory_tracker);
        }
        self.groups[group_idx].remaining_series_count -= 1;
        self.current_series_index += 1;
        Ok(())
    }

    pub fn compute_next_output_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let group_idx = self.remaining_groups[self.next_group_idx];
        self.next_group_idx += 1;
        let (mut data, mixed) = self.groups[group_idx].aggregation.compute_output_series(
            &self.param_data,
            &self.time_range,
            &self.memory_tracker,
        )?;
        if mixed {
            emit_mixed_floats_histograms(
                &mut self.annotations,
                self.inner_expression_position,
                &mut self.have_emitted_mixed_floats_and_histograms_warning,
            );
        }
        self.groups[group_idx]
            .aggregation
            .close(&self.memory_tracker);
        let _ = &mut data;
        Ok(data)
    }

    pub fn is_next_output_series_complete(&self) -> bool {
        self.remaining_groups
            .get(self.next_group_idx)
            .is_none_or(|idx| self.groups[*idx].remaining_series_count == 0)
    }

    pub fn has_more_output_series(&self) -> bool {
        self.next_group_idx < self.remaining_groups.len()
    }

    fn emit_annotation(&self) -> EmitAnnotationFunc {
        let metric = self
            .metric_names
            .get(self.current_series_index)
            .cloned()
            .unwrap_or_default();
        let pos = self.inner_expression_position;
        Box::new(move |generator| {
            let annotation = generator(&metric, pos);
            AGGREGATION_ANNOTATIONS.with(|sink| sink.borrow_mut().push(annotation));
        })
    }

    fn drain_annotations(&mut self) {
        AGGREGATION_ANNOTATIONS.with(|sink| {
            for annotation in sink.borrow_mut().drain(..) {
                self.annotations.add(annotation);
            }
        });
    }

    pub fn finished_reading(&mut self) {
        if !self.param_data.samples.is_empty() {
            let mut samples = std::mem::take(&mut self.param_data.samples);
            crate::types::pool::put_fpoint_slice(&mut samples, &self.memory_tracker);
        }
        for group_idx in self.remaining_groups.iter().skip(self.next_group_idx) {
            self.groups[*group_idx]
                .aggregation
                .close(&self.memory_tracker);
        }
        self.next_group_idx = 0;
        self.next_inner_series_idx = 0;
    }
}

thread_local! {
    static AGGREGATION_ANNOTATIONS: std::cell::RefCell<Vec<crate::types::annotations::Annotation>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn first_labels_for_key(
    inner_series: &[SeriesMetadata],
    group_key: &super::common::SeriesToGroupLabelsBytesFunc,
    key: &[u8],
) -> mimir_tsdb::labels::Labels {
    inner_series
        .iter()
        .find(|series| group_key(&series.labels) == key)
        .map(|series| series.labels.clone())
        .unwrap_or_default()
}

pub struct Aggregation {
    pub inner: Box<dyn InstantVectorOperator>,
    pub aggregator: Aggregator,
    expression_position: PositionRange,
    /// Parameter warnings Go emits from SeriesMetadata, i.e. only when the operator is actually read.
    pending_param_warnings: Vec<Annotation>,
}

impl Aggregation {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        time_range: QueryTimeRange,
        grouping: Vec<String>,
        without: bool,
        op: ItemType,
        memory_tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Result<Self, Error> {
        let aggregator = Aggregator::new(
            op,
            grouping,
            without,
            memory_tracker,
            time_range,
            inner.expression_position(),
        )?;
        Ok(Self {
            inner,
            aggregator,
            expression_position,
            pending_param_warnings: Vec::new(),
        })
    }

    pub fn set_param_data(&mut self, data: ScalarData) {
        self.aggregator.set_param_data(data);
    }

    pub fn add_pending_param_warning(&mut self, annotation: Annotation) {
        self.pending_param_warnings.push(annotation);
    }
}

impl Operator for Aggregation {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.inner.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.aggregator.finished_reading();
        self.inner.finished_reading()
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (stats, child) = self.inner.finalize()?;
        self.aggregator.annotations.merge(&child);
        Ok((stats, self.aggregator.annotations.clone()))
    }
}

impl SeriesOperator for Aggregation {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        for annotation in std::mem::take(&mut self.pending_param_warnings) {
            self.aggregator.annotations.add(annotation);
        }
        let mut matchers = matchers.to_vec();
        if !matchers.is_empty() && !self.aggregator.grouping.is_empty() {
            if self.aggregator.without {
                matchers.clear();
            } else {
                matchers.retain(|matcher| {
                    self.aggregator
                        .grouping
                        .iter()
                        .any(|name| name == &matcher.name)
                });
            }
        }
        let mut inner = self
            .inner
            .series_metadata(&matchers, self.aggregator.memory_tracker.clone())?;
        let result = self.aggregator.compute_groups(&inner);
        crate::types::pool::put_series_metadata_slice(&mut inner, &self.aggregator.memory_tracker);
        result
    }
}

impl InstantVectorOperator for Aggregation {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if !self.aggregator.has_more_output_series() {
            return Err(Error::Eos);
        }
        while !self.aggregator.is_next_output_series_complete() {
            let mut data = self.inner.next_series()?;
            self.aggregator
                .accumulate_next_inner_series(&mut data, true)?;
        }
        self.aggregator.compute_next_output_series()
    }
}
