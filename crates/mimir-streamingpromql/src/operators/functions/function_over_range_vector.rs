//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/function_over_range_vector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::annotations::{Annotation, Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, ScalarData, SeriesMetadata};
use crate::types::operator::{
    InstantVectorOperator, Operator, PrepareParams, RangeVectorOperator, ScalarOperator, EOS,
};
use crate::types::pool::{put_fpoint_slice, put_hpoint_slice};
use crate::types::stats::finalize_and_combine;

use super::common::{FunctionOverRangeVectorDefinition, RangeVectorSeriesValidationFunction};

pub struct FunctionOverRangeVector {
    pub inner: Box<dyn RangeVectorOperator>,
    pub scalar_args: Vec<Box<dyn ScalarOperator>>,
    pub memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    pub func: FunctionOverRangeVectorDefinition,
    annotations: Annotations,
    scalar_args_data: Vec<ScalarData>,
    metric_names: Vec<String>,
    current_series_index: usize,
    time_range: QueryTimeRange,
    enable_delayed_name_removal: bool,
    expression_position: PositionRange,
    series_validation_func: Option<Box<RangeVectorSeriesValidationFunction>>,
}

impl FunctionOverRangeVector {
    pub fn new(
        inner: Box<dyn RangeVectorOperator>,
        scalar_args: Vec<Box<dyn ScalarOperator>>,
        memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        func: FunctionOverRangeVectorDefinition,
        expression_position: PositionRange,
        time_range: QueryTimeRange,
        enable_delayed_name_removal: bool,
    ) -> Self {
        let series_validation_func = func
            .series_validation_func_factory
            .as_ref()
            .map(|factory| factory());
        Self {
            inner,
            scalar_args,
            memory_consumption_tracker,
            func,
            annotations: Annotations::new(),
            scalar_args_data: Vec::new(),
            metric_names: Vec::new(),
            current_series_index: 0,
            time_range,
            enable_delayed_name_removal,
            expression_position,
            series_validation_func,
        }
    }

    fn process_scalar_args(&mut self) -> Result<(), Error> {
        self.scalar_args_data.clear();
        for arg in &mut self.scalar_args {
            self.scalar_args_data.push(arg.get_values()?);
        }
        Ok(())
    }

    fn metric_name(&self) -> String {
        self.metric_names
            .get(self.current_series_index)
            .cloned()
            .unwrap_or_default()
    }

    fn annotation_position(&self) -> PositionRange {
        if self.func.use_first_argument_position_for_annotations {
            if let Some(arg) = self.scalar_args.first() {
                return arg.expression_position();
            }
        }
        self.inner.expression_position()
    }

    fn apply_annotations(&mut self, emitted: Vec<Annotation>) {
        for annotation in emitted {
            self.annotations.add(annotation);
        }
    }
}

impl Operator for FunctionOverRangeVector {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.inner.close();
        for arg in &mut self.scalar_args {
            arg.close();
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker.clone())?;
        for arg in &mut self.scalar_args {
            arg.prepare(params, tracker.clone())?;
        }
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()?;
        for arg in &mut self.scalar_args {
            arg.after_prepare()?;
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        for data in &mut self.scalar_args_data {
            put_fpoint_slice(&mut data.samples, &self.memory_consumption_tracker);
        }
        self.scalar_args_data.clear();
        self.inner.finished_reading()?;
        for arg in &mut self.scalar_args {
            arg.finished_reading()?;
        }
        Ok(())
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let mut ops: Vec<&mut dyn Operator> = Vec::with_capacity(1 + self.scalar_args.len());
        ops.push(self.inner.as_mut());
        for arg in &mut self.scalar_args {
            ops.push(arg.as_mut());
        }
        let (stats, child) = finalize_and_combine(ops)?;
        self.annotations.merge(&child);
        Ok((stats, self.annotations.clone()))
    }
}

impl crate::types::operator::SeriesOperator for FunctionOverRangeVector {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.process_scalar_args()?;
        let metadata = self.inner.series_metadata(matchers, tracker)?;
        self.metric_names = metadata
            .iter()
            .map(|m| m.labels.get("__name__").to_string())
            .collect();
        if let Some(func) = &self.func.series_metadata_function.func {
            return func(
                metadata,
                &self.memory_consumption_tracker,
                self.enable_delayed_name_removal,
            );
        }
        Ok(metadata)
    }
}

impl InstantVectorOperator for FunctionOverRangeVector {
    #[allow(clippy::type_complexity)]
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.inner.next_series()?;
        let mut data = InstantVectorSeriesData::default();
        let metric_name = self.metric_name();
        loop {
            let step = match self.inner.next_step_samples() {
                Ok(step) => step,
                Err(err) if err.is_eos() => {
                    let annotation_position = self.annotation_position();
                    if let Some(validate) = &mut self.series_validation_func {
                        let pos = annotation_position;
                        let emitted = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
                        {
                            let emitted_for_closure = std::sync::Arc::clone(&emitted);
                            let metric_name_for_closure = metric_name.clone();
                            let emit = move |generator: Box<
                                dyn Fn(&str, PositionRange) -> Annotation + Send + Sync,
                            >| {
                                let mut target = match emitted_for_closure.lock() {
                                    Ok(target) => target,
                                    Err(poisoned) => poisoned.into_inner(),
                                };
                                target.push(generator(&metric_name_for_closure, pos));
                            };
                            validate(&data, &metric_name, &emit);
                        }
                        self.apply_annotations(std::mem::take(&mut *match emitted.lock() {
                            Ok(target) => target,
                            Err(poisoned) => poisoned.into_inner(),
                        }));
                    }
                    self.current_series_index += 1;
                    return Ok(data);
                }
                Err(err) => return Err(err),
            };
            let pos = self.annotation_position();
            let emitted = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let result = {
                let emitted_for_closure = std::sync::Arc::clone(&emitted);
                let metric_name_for_closure = metric_name.clone();
                let emit = move |generator: Box<
                    dyn Fn(&str, PositionRange) -> Annotation + Send + Sync,
                >| {
                    let mut target = match emitted_for_closure.lock() {
                        Ok(target) => target,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    target.push(generator(&metric_name_for_closure, pos));
                };
                let Some(step_func) = &self.func.step_func else {
                    return Err(Error::NotSupported(
                        "missing range vector step function".into(),
                    ));
                };
                step_func(
                    &step,
                    &self.scalar_args_data,
                    self.time_range,
                    &emit,
                    &self.memory_consumption_tracker,
                )
            };
            self.apply_annotations(std::mem::take(&mut *match emitted.lock() {
                Ok(target) => target,
                Err(poisoned) => poisoned.into_inner(),
            }));
            let result = result?;
            if result.has_float {
                if data.floats.is_empty() {
                    let remaining = self
                        .time_range
                        .step_count
                        .saturating_sub(self.time_range.point_index(step.step_t).max(0) as usize);
                    data.floats = crate::types::pool::get_fpoint_slice(
                        remaining,
                        &self.memory_consumption_tracker,
                    )?;
                }
                data.floats
                    .push(crate::types::data::FPoint::new(step.step_t, result.f));
            }
            if let Some(h) = result.h {
                if data.histograms.is_empty() {
                    let remaining = self
                        .time_range
                        .step_count
                        .saturating_sub(self.time_range.point_index(step.step_t).max(0) as usize);
                    data.histograms = crate::types::pool::get_hpoint_slice(
                        remaining,
                        &self.memory_consumption_tracker,
                    )?;
                }
                data.histograms
                    .push(crate::types::data::HPoint::new(step.step_t, Some(h)));
            }
        }
    }
}

#[allow(dead_code)]
fn _unused_eos(err: Error) -> bool {
    err.is_eos()
}

#[allow(dead_code)]
fn _unused_hpoints(
    points: &mut Vec<crate::types::data::HPoint>,
    tracker: &MemoryConsumptionTracker,
) {
    put_hpoint_slice(points, tracker);
}

#[allow(dead_code)]
const _EOS: Error = EOS;
