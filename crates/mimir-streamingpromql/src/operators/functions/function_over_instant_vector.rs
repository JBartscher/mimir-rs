//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/function_over_instant_vector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, ScalarData};
use crate::types::operator::{InstantVectorOperator, Operator, PrepareParams, ScalarOperator};
use crate::types::pool::put_fpoint_slice;
use crate::types::stats::finalize_and_combine;

use super::common::FunctionOverInstantVectorDefinition;

pub struct FunctionOverInstantVector {
    pub inner: Box<dyn InstantVectorOperator>,
    pub scalar_args: Vec<Box<dyn ScalarOperator>>,
    pub memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    pub func: FunctionOverInstantVectorDefinition,
    expression_position: PositionRange,
    time_range: QueryTimeRange,
    enable_delayed_name_removal: bool,
    scalar_args_data: Vec<ScalarData>,
}

impl FunctionOverInstantVector {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        scalar_args: Vec<Box<dyn ScalarOperator>>,
        memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        func: FunctionOverInstantVectorDefinition,
        expression_position: PositionRange,
        time_range: QueryTimeRange,
        enable_delayed_name_removal: bool,
    ) -> Self {
        Self {
            inner,
            scalar_args,
            memory_consumption_tracker,
            func,
            expression_position,
            time_range,
            enable_delayed_name_removal,
            scalar_args_data: Vec::new(),
        }
    }

    fn process_scalar_args(&mut self) -> Result<(), Error> {
        self.scalar_args_data.clear();
        for arg in &mut self.scalar_args {
            self.scalar_args_data.push(arg.get_values()?);
        }
        Ok(())
    }
}

impl Operator for FunctionOverInstantVector {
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
        finalize_and_combine(ops)
    }
}

impl crate::types::operator::SeriesOperator for FunctionOverInstantVector {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<crate::types::data::SeriesMetadata>, Error> {
        self.process_scalar_args()?;
        let metadata = self.inner.series_metadata(matchers, tracker)?;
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

impl InstantVectorOperator for FunctionOverInstantVector {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let series = self.inner.next_series()?;
        (self.func.series_data_func)(
            series,
            &self.scalar_args_data,
            self.time_range,
            &self.memory_consumption_tracker,
        )
    }
}
