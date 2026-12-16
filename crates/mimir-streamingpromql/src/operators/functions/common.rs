//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/common.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::FloatHistogram;

use crate::types::annotations::{Annotation, AnnotationKind, Error};
use crate::types::data::{
    InstantVectorSeriesData, QueryTimeRange, RangeVectorStepView, ScalarData, SeriesMetadata,
};
use crate::types::pool::{put_hpoint_slice, put_series_metadata_slice, LabelsMemoryAccounting};

pub type SeriesMetadataFunction = dyn Fn(Vec<SeriesMetadata>, &MemoryConsumptionTracker, bool) -> Result<Vec<SeriesMetadata>, Error>
    + Send
    + Sync;

#[derive(Clone, Default)]
pub struct SeriesMetadataFunctionDefinition {
    pub func: Option<Arc<SeriesMetadataFunction>>,
}

impl std::fmt::Debug for SeriesMetadataFunctionDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeriesMetadataFunctionDefinition")
            .field("present", &self.func.is_some())
            .finish()
    }
}

pub type InstantVectorSeriesFunction = dyn Fn(
        InstantVectorSeriesData,
        &[ScalarData],
        QueryTimeRange,
        &MemoryConsumptionTracker,
    ) -> Result<InstantVectorSeriesData, Error>
    + Send
    + Sync;

#[derive(Clone)]
pub struct FunctionOverInstantVectorDefinition {
    pub series_data_func: Arc<InstantVectorSeriesFunction>,
    pub series_metadata_function: SeriesMetadataFunctionDefinition,
}

impl std::fmt::Debug for FunctionOverInstantVectorDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FunctionOverInstantVectorDefinition")
            .finish()
    }
}

impl FunctionOverInstantVectorDefinition {
    pub fn new(series_data_func: Arc<InstantVectorSeriesFunction>) -> Self {
        Self {
            series_data_func,
            series_metadata_function: SeriesMetadataFunctionDefinition::default(),
        }
    }

    pub fn with_metadata(mut self, func: Arc<SeriesMetadataFunction>) -> Self {
        self.series_metadata_function = SeriesMetadataFunctionDefinition { func: Some(func) };
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct RangeVectorStepResult {
    pub f: f64,
    pub has_float: bool,
    pub h: Option<Arc<FloatHistogram>>,
}

impl RangeVectorStepResult {
    pub fn none() -> Self {
        Self::default()
    }

    pub fn float(f: f64) -> Self {
        Self {
            f,
            has_float: true,
            h: None,
        }
    }

    pub fn histogram(h: Arc<FloatHistogram>) -> Self {
        Self {
            f: 0.0,
            has_float: false,
            h: Some(h),
        }
    }
}

pub type AnnotationGenerator = Box<dyn Fn(&str, PositionRange) -> Annotation + Send + Sync>;
pub type EmitAnnotation<'a> = dyn Fn(AnnotationGenerator) + Send + Sync + 'a;

pub type RangeVectorStepFunction = dyn Fn(
        &RangeVectorStepView<'_>,
        &[ScalarData],
        QueryTimeRange,
        &EmitAnnotation,
        &MemoryConsumptionTracker,
    ) -> Result<RangeVectorStepResult, Error>
    + Send
    + Sync;

pub type RangeVectorSeriesValidationFunction =
    dyn FnMut(&InstantVectorSeriesData, &str, &EmitAnnotation) + Send;

#[derive(Clone, Default)]
pub struct FunctionOverRangeVectorDefinition {
    pub step_func: Option<Arc<RangeVectorStepFunction>>,
    pub series_validation_func_factory:
        Option<Arc<dyn Fn() -> Box<RangeVectorSeriesValidationFunction> + Send + Sync>>,
    pub series_metadata_function: SeriesMetadataFunctionDefinition,
    pub needs_series_names_for_annotations: bool,
    pub use_first_argument_position_for_annotations: bool,
    pub fast_float_func: Option<crate::types::operator::FastFloatRangeFunc>,
}

impl std::fmt::Debug for FunctionOverRangeVectorDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FunctionOverRangeVectorDefinition")
            .field("step_func", &self.step_func.is_some())
            .field(
                "series_validation_func_factory",
                &self.series_validation_func_factory.is_some(),
            )
            .field(
                "needs_series_names_for_annotations",
                &self.needs_series_names_for_annotations,
            )
            .field(
                "use_first_argument_position_for_annotations",
                &self.use_first_argument_position_for_annotations,
            )
            .finish()
    }
}

impl FunctionOverRangeVectorDefinition {
    pub fn new(step_func: Arc<RangeVectorStepFunction>) -> Self {
        Self {
            step_func: Some(step_func),
            ..Self::default()
        }
    }

    pub fn with_metadata(mut self, func: Arc<SeriesMetadataFunction>) -> Self {
        self.series_metadata_function = SeriesMetadataFunctionDefinition { func: Some(func) };
        self
    }

    pub fn with_validation_factory(
        mut self,
        factory: Arc<dyn Fn() -> Box<RangeVectorSeriesValidationFunction> + Send + Sync>,
    ) -> Self {
        self.series_validation_func_factory = Some(factory);
        self
    }

    pub fn with_fast_float_func(
        mut self,
        func: crate::types::operator::FastFloatRangeFunc,
    ) -> Self {
        self.fast_float_func = Some(func);
        self
    }

    pub fn with_series_names(mut self) -> Self {
        self.needs_series_names_for_annotations = true;
        self
    }
}

pub fn drop_series_name(
    mut metadata: Vec<SeriesMetadata>,
    tracker: &MemoryConsumptionTracker,
    enable_delayed_name_removal: bool,
) -> Result<Vec<SeriesMetadata>, Error> {
    if enable_delayed_name_removal {
        for m in &mut metadata {
            m.drop_name = true;
        }
        return Ok(metadata);
    }
    for m in &mut metadata {
        let old_labels = std::mem::take(&mut m.labels);
        tracker.decrease_memory_consumption_for_labels_compat(&old_labels);
        m.labels = old_labels.drop_metric_name();
        tracker.increase_memory_consumption_for_labels_compat(&m.labels)?;
    }
    Ok(metadata)
}

pub fn drop_series_name_definition() -> SeriesMetadataFunctionDefinition {
    SeriesMetadataFunctionDefinition {
        func: Some(Arc::new(drop_series_name)),
    }
}

pub fn float_transformation_func(
    transform: impl Fn(f64) -> f64 + Send + Sync + 'static,
) -> Arc<InstantVectorSeriesFunction> {
    let transform = Arc::new(transform);
    Arc::new(move |mut data, _, _, _| {
        for p in &mut data.floats {
            p.f = transform(p.f);
        }
        Ok(data)
    })
}

pub fn float_transformation_drop_histograms_func(
    transform: impl Fn(f64) -> f64 + Send + Sync + 'static,
) -> Arc<InstantVectorSeriesFunction> {
    let transform = Arc::new(transform);
    Arc::new(move |mut data, _, _, tracker| {
        put_hpoint_slice(&mut data.histograms, tracker);
        for p in &mut data.floats {
            p.f = transform(p.f);
        }
        Ok(data)
    })
}

pub fn drop_histograms(
    mut data: InstantVectorSeriesData,
    _scalar_args: &[ScalarData],
    _time_range: QueryTimeRange,
    tracker: &MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, Error> {
    put_hpoint_slice(&mut data.histograms, tracker);
    Ok(data)
}

pub fn passthrough_data(
    data: InstantVectorSeriesData,
    _scalar_args: &[ScalarData],
    _time_range: QueryTimeRange,
    _tracker: &MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, Error> {
    Ok(data)
}

pub fn annotation_generator(
    f: impl Fn(&str, PositionRange) -> Annotation + Send + Sync + 'static,
) -> AnnotationGenerator {
    Box::new(f)
}

pub fn emit_annotation(
    emit_annotation: &EmitAnnotation,
    f: impl Fn(PositionRange) -> Annotation + Send + Sync + 'static,
) {
    emit_annotation(Box::new(move |_, pos| f(pos)));
}

pub fn emit_metric_annotation(
    emit_annotation: &EmitAnnotation,
    f: impl Fn(&str, PositionRange) -> Annotation + Send + Sync + 'static,
) {
    emit_annotation(Box::new(move |metric_name, pos| f(metric_name, pos)));
}

pub fn simple_warning(
    base: impl Into<String>,
) -> impl Fn(&str, PositionRange) -> Annotation + Send + Sync {
    let base = base.into();
    move |_metric, pos| Annotation::simple(AnnotationKind::Warning, base.clone(), pos)
}

pub fn simple_info(
    base: impl Into<String>,
) -> impl Fn(&str, PositionRange) -> Annotation + Send + Sync {
    let base = base.into();
    move |_metric, pos| Annotation::simple(AnnotationKind::Info, base.clone(), pos)
}

pub fn put_metadata_slice(metadata: &mut Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
    put_series_metadata_slice(metadata, tracker);
}
