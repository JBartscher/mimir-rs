//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/functions.go
//! and function_registry.go.

use std::sync::{Arc, LazyLock};

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::cortexpb;
use mimir_proto::streamingpromqlpb::rangevectorsplitting::{
    CountOverTimeIntermediate, CountOverTimeIntermediateList, FirstLastOverTimeIntermediate,
    FirstLastOverTimeIntermediateList, MinMaxOverTimeIntermediate, MinMaxOverTimeIntermediateList,
    PresentOverTimeIntermediate, PresentOverTimeIntermediateList, SumOverTimeIntermediate,
    SumOverTimeIntermediateList,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramErrorKind, HistogramSpan};
use prost::Message;

use super::cache::SplitCodec;
use super::operator::{new_splitting_function_over_range_vector, SplitOperatorArgs};
use crate::operators::functions::common::{
    emit_metric_annotation, EmitAnnotation, FunctionOverRangeVectorDefinition,
};
use crate::operators::functions::native_histograms::native_histogram_error_result;
use crate::operators::functions::range_vectors::{
    count_over_time_definition, emit_agg_mismatched, first_over_time_definition,
    kahan_sum_histograms, last_over_time_definition, max_over_time_definition,
    min_over_time_definition, present_over_time_definition, sum_over_time_definition,
};
use crate::operators::functions::Function;
use crate::types::annotations::{
    new_histogram_ignored_in_mixed_range_info, new_mixed_exponential_custom_histograms_warning,
    new_mixed_floats_histograms_warning,
};
use crate::types::data::{FPoint, HPoint, QueryTimeRange, RangeVectorStepData};
use crate::types::{Error, InstantVectorOperator};

/// Go `SplitGenerateFunc`: `hasValue` is false when the series has no data in the range, so it is
/// left out of the cache entry.
pub type SplitGenerateFunc<T> = fn(
    &RangeVectorStepData,
    &EmitAnnotation,
    &MemoryConsumptionTracker,
) -> Result<(T, bool), Error>;

/// Go `SplitCombineFunc`.
pub type SplitCombineFunc<T> = fn(
    &[T],
    i64,
    i64,
    &EmitAnnotation,
    &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error>;

/// Go `SplitOperatorFactory`.
pub type SplitOperatorFactory =
    fn(SplitOperatorArgs) -> Result<Box<dyn InstantVectorOperator>, Error>;

/// Go `SplitFunctionRegistry`.
pub fn split_operator_factory(function: Function) -> Option<SplitOperatorFactory> {
    Some(match function {
        Function::SumOverTime => split_sum_over_time,
        Function::CountOverTime => split_count_over_time,
        Function::MinOverTime => split_min_over_time,
        Function::MaxOverTime => split_max_over_time,
        Function::Rate => super::rate_functions::split_rate,
        Function::Increase => super::rate_functions::split_increase,
        Function::FirstOverTime => split_first_over_time,
        Function::LastOverTime => split_last_over_time,
        Function::AvgOverTime => super::avg_function::split_avg_over_time,
        Function::PresentOverTime => split_present_over_time,
        _ => return None,
    })
}

pub fn is_split_function(function: Function) -> bool {
    split_operator_factory(function).is_some()
}

/// Go `NewSplitOperatorFactory`.
pub(super) fn new_split_operator<T: Clone + Send + Sync + 'static>(
    args: SplitOperatorArgs,
    generate: SplitGenerateFunc<T>,
    combine: SplitCombineFunc<T>,
    codec: Arc<dyn SplitCodec<T>>,
    func_def: FunctionOverRangeVectorDefinition,
    func_id: Function,
) -> Result<Box<dyn InstantVectorOperator>, Error> {
    Ok(Box::new(new_splitting_function_over_range_vector(
        args, func_id, func_def, generate, combine, codec,
    )?))
}

macro_rules! list_codec {
    ($codec:ident, $t:ty, $list:ty, $what:literal) => {
        pub struct $codec;

        impl $crate::optimize::plan::rangevectorsplitting::planning::cache::SplitCodec<$t>
            for $codec
        {
            fn marshal(&self, results: &[$t]) -> Result<Vec<u8>, String> {
                type List = $list;
                Ok(List {
                    results: results.to_vec(),
                }
                .encode_to_vec())
            }

            fn unmarshal(&self, data: &[u8]) -> Result<Vec<$t>, String> {
                <$list>::decode(data)
                    .map(|list| list.results)
                    .map_err(|e| format!(concat!("unmarshaling ", $what, " list: {}"), e))
            }
        }
    };
}
pub(super) use list_codec;

list_codec!(
    SumOverTimeCodec,
    SumOverTimeIntermediate,
    SumOverTimeIntermediateList,
    "sum_over_time"
);
list_codec!(
    CountOverTimeCodec,
    CountOverTimeIntermediate,
    CountOverTimeIntermediateList,
    "count_over_time"
);
list_codec!(
    MinMaxOverTimeCodec,
    MinMaxOverTimeIntermediate,
    MinMaxOverTimeIntermediateList,
    "min/max_over_time"
);
list_codec!(
    FirstLastOverTimeCodec,
    FirstLastOverTimeIntermediate,
    FirstLastOverTimeIntermediateList,
    "first/last_over_time"
);
list_codec!(
    PresentOverTimeCodec,
    PresentOverTimeIntermediate,
    PresentOverTimeIntermediateList,
    "present_over_time"
);

static COUNT_OVER_TIME: LazyLock<FunctionOverRangeVectorDefinition> =
    LazyLock::new(count_over_time_definition);
static MIN_OVER_TIME: LazyLock<FunctionOverRangeVectorDefinition> =
    LazyLock::new(min_over_time_definition);
static MAX_OVER_TIME: LazyLock<FunctionOverRangeVectorDefinition> =
    LazyLock::new(max_over_time_definition);
static FIRST_OVER_TIME: LazyLock<FunctionOverRangeVectorDefinition> =
    LazyLock::new(first_over_time_definition);
static LAST_OVER_TIME: LazyLock<FunctionOverRangeVectorDefinition> =
    LazyLock::new(last_over_time_definition);

pub(super) fn emit_annotation_noop(_: crate::operators::functions::common::AnnotationGenerator) {}

pub(super) fn float_points(step: &RangeVectorStepData) -> (&[FPoint], &[FPoint]) {
    step.floats
        .as_ref()
        .map(|v| v.points())
        .unwrap_or((&[], &[]))
}

pub(super) fn histogram_points(step: &RangeVectorStepData) -> (&[HPoint], &[HPoint]) {
    step.histograms
        .as_ref()
        .map(|v| v.points())
        .unwrap_or((&[], &[]))
}

fn step_func(
    def: &FunctionOverRangeVectorDefinition,
    step: &RangeVectorStepData,
    emit: &EmitAnnotation,
    tracker: &MemoryConsumptionTracker,
) -> Result<crate::operators::functions::common::RangeVectorStepResult, Error> {
    let f = def
        .step_func
        .as_ref()
        .ok_or_else(|| Error::Message("missing range vector step function".into()))?;
    f(
        &step.as_view(),
        &[],
        QueryTimeRange::default(),
        emit,
        tracker,
    )
}

/// Go `mimirpb.FromFloatHistogramToHistogramProto(0, h)`.
pub fn to_histogram_proto(h: &FloatHistogram) -> cortexpb::Histogram {
    let spans = |spans: &[HistogramSpan]| {
        spans
            .iter()
            .map(|s| cortexpb::BucketSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect()
    };
    cortexpb::Histogram {
        count: Some(cortexpb::histogram::Count::CountFloat(h.count)),
        sum: h.sum,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(h.zero_count)),
        negative_spans: spans(&h.negative_spans),
        negative_deltas: Vec::new(),
        negative_counts: h.negative_buckets.clone(),
        positive_spans: spans(&h.positive_spans),
        positive_deltas: Vec::new(),
        positive_counts: h.positive_buckets.clone(),
        reset_hint: h.counter_reset_hint as i32,
        timestamp: 0,
        custom_values: h.custom_values.clone(),
    }
}

/// Go `mimirpb.FromFloatHistogramProtoToFloatHistogram`.
pub fn from_histogram_proto(p: &cortexpb::Histogram) -> FloatHistogram {
    let spans = |spans: &[cortexpb::BucketSpan]| {
        spans
            .iter()
            .map(|s| HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect()
    };
    FloatHistogram {
        counter_reset_hint: CounterResetHint::from_u8(p.reset_hint as u8),
        schema: p.schema,
        zero_threshold: p.zero_threshold,
        zero_count: match p.zero_count {
            Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(zc)) => zc,
            _ => 0.0,
        },
        count: match p.count {
            Some(cortexpb::histogram::Count::CountFloat(c)) => c,
            _ => 0.0,
        },
        sum: p.sum,
        positive_spans: spans(&p.positive_spans),
        negative_spans: spans(&p.negative_spans),
        positive_buckets: p.positive_counts.clone(),
        negative_buckets: p.negative_counts.clone(),
        custom_values: p.custom_values.clone(),
    }
}

/// Go `functions.NativeHistogramErrorToAnnotation`.
pub(super) fn native_histogram_error_to_annotation(
    err: mimir_tsdb::chunkenc::HistogramValidationError,
    emit: &EmitAnnotation,
) -> Result<(), Error> {
    native_histogram_error_result(err, emit)
}

/// Whether an operator error carries Go's `histogram.ErrHistogramsIncompatibleSchema`.
pub(super) fn is_incompatible_schema(err: &Error) -> bool {
    matches!(err, Error::Message(message) if message == HistogramErrorKind::IncompatibleSchema.sentinel_message())
}

fn split_sum_over_time(args: SplitOperatorArgs) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        sum_over_time_generate,
        sum_over_time_combine,
        Arc::new(SumOverTimeCodec),
        sum_over_time_definition(),
        Function::SumOverTime,
    )
}

fn sum_over_time_generate(
    step: &RangeVectorStepData,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(SumOverTimeIntermediate, bool), Error> {
    let (f_head, f_tail) = float_points(step);
    let (h_head, h_tail) = histogram_points(step);
    let have_floats = !f_head.is_empty() || !f_tail.is_empty();
    let have_histograms = !h_head.is_empty() || !h_tail.is_empty();
    if !have_floats && !have_histograms {
        return Ok((SumOverTimeIntermediate::default(), false));
    }

    // Mixed floats and histograms are summed separately; combine rejects the mix, so an empty
    // result here can't be mistaken for a valid one when combined with other ranges.
    let mut result = SumOverTimeIntermediate::default();
    if have_floats {
        let (mut sum, mut c) = (0.0, 0.0);
        for p in f_head.iter().chain(f_tail) {
            (sum, c) = crate::floats::kahan_sum_inc(p.f, sum, c);
        }
        result.sum_f = sum;
        // The compensation is kept separately and added with Kahan summation when combining, to
        // avoid losing precision.
        result.sum_c = c;
        result.has_float = true;
    }
    if have_histograms {
        match kahan_sum_histograms(h_head, h_tail, emit) {
            Ok((h, comp)) => {
                result.sum_h = Some(to_histogram_proto(&h));
                result.comp_h = comp.as_ref().map(to_histogram_proto);
            }
            Err(err) if err.kind == HistogramErrorKind::IncompatibleSchema => {
                emit_metric_annotation(emit, new_mixed_exponential_custom_histograms_warning);
                return Ok((
                    SumOverTimeIntermediate {
                        force_empty_result: true,
                        ..Default::default()
                    },
                    true,
                ));
            }
            Err(err) => return Err(err.into()),
        }
    }
    Ok((result, true))
}

fn sum_over_time_combine(
    pieces: &[SumOverTimeIntermediate],
    _: i64,
    _: i64,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    let mut have_floats = false;
    let (mut sum_f, mut c) = (0.0, 0.0);
    let mut sum_h: Option<FloatHistogram> = None;
    let mut comp_h: Option<FloatHistogram> = None;
    let mut nhcb_bounds_reconciled_seen = false;

    let mut add_to_sum_h =
        |h: FloatHistogram| -> Result<(), mimir_tsdb::chunkenc::HistogramValidationError> {
            let Some(sum) = sum_h.as_mut() else {
                sum_h = Some(h);
                return Ok(());
            };
            let (new_comp, _, reconciled) =
                mimir_tsdb::chunkenc::FloatHistogram::kahan_add(sum, &h, comp_h.take())?;
            comp_h = Some(new_comp);
            nhcb_bounds_reconciled_seen |= reconciled;
            Ok(())
        };

    for p in pieces {
        if p.force_empty_result {
            return Ok((0.0, false, None));
        }
        if p.has_float {
            have_floats = true;
            (sum_f, c) = crate::floats::kahan_sum_inc(p.sum_f, sum_f, c);
            (sum_f, c) = crate::floats::kahan_sum_inc(p.sum_c, sum_f, c);
        }
        if let Some(h) = &p.sum_h {
            if let Err(err) = add_to_sum_h(from_histogram_proto(h)) {
                native_histogram_error_to_annotation(err, emit)?;
                return Ok((0.0, false, None));
            }
            // CompH is absent for pieces written before compensations were stored and for
            // pieces with a single sample.
            if let Some(comp) = &p.comp_h {
                if let Err(err) = add_to_sum_h(from_histogram_proto(comp)) {
                    native_histogram_error_to_annotation(err, emit)?;
                    return Ok((0.0, false, None));
                }
            }
        }
    }

    if have_floats && sum_h.is_some() {
        emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
        return Ok((0.0, false, None));
    }
    if nhcb_bounds_reconciled_seen {
        emit_agg_mismatched(emit);
    }
    if let (Some(sum), Some(comp)) = (sum_h.as_mut(), comp_h.as_ref()) {
        // Plain Add, not KahanAdd, applies the final compensation.
        if let Err(err) = mimir_tsdb::chunkenc::FloatHistogram::add(sum, comp) {
            native_histogram_error_to_annotation(err, emit)?;
            return Ok((0.0, false, None));
        }
    }
    Ok((sum_f + c, have_floats, sum_h))
}

fn split_count_over_time(args: SplitOperatorArgs) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        count_over_time_generate,
        count_over_time_combine,
        Arc::new(CountOverTimeCodec),
        count_over_time_definition(),
        Function::CountOverTime,
    )
}

fn count_over_time_generate(
    step: &RangeVectorStepData,
    emit: &EmitAnnotation,
    tracker: &MemoryConsumptionTracker,
) -> Result<(CountOverTimeIntermediate, bool), Error> {
    let result = step_func(&COUNT_OVER_TIME, step, emit, tracker)?;
    Ok((
        CountOverTimeIntermediate {
            f: result.f,
            has_float: result.has_float,
        },
        result.has_float,
    ))
}

fn count_over_time_combine(
    pieces: &[CountOverTimeIntermediate],
    _: i64,
    _: i64,
    _: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    let mut total_count = 0.0;
    let mut has_value = false;
    for p in pieces {
        if p.has_float {
            has_value = true;
            total_count += p.f;
        }
    }
    Ok((total_count, has_value, None))
}

fn split_min_over_time(args: SplitOperatorArgs) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        min_over_time_generate,
        min_over_time_combine,
        Arc::new(MinMaxOverTimeCodec),
        min_over_time_definition(),
        Function::MinOverTime,
    )
}

fn split_max_over_time(args: SplitOperatorArgs) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        max_over_time_generate,
        max_over_time_combine,
        Arc::new(MinMaxOverTimeCodec),
        max_over_time_definition(),
        Function::MaxOverTime,
    )
}

/// min/max_over_time() always return no histogram, but histogram presence is tracked so combine
/// can emit the mixed-range annotation the unsplit function emits. The step function's own
/// annotations are dropped: combine emits them.
fn min_max_over_time_generate(
    def: &FunctionOverRangeVectorDefinition,
    step: &RangeVectorStepData,
    tracker: &MemoryConsumptionTracker,
) -> Result<(MinMaxOverTimeIntermediate, bool), Error> {
    let result = step_func(def, step, &emit_annotation_noop, tracker)?;
    let result = MinMaxOverTimeIntermediate {
        f: result.f,
        has_float: result.has_float,
        has_histogram: step.histograms.as_ref().is_some_and(|h| h.any()),
    };
    let has_value = result.has_float || result.has_histogram;
    Ok((result, has_value))
}

fn min_over_time_generate(
    step: &RangeVectorStepData,
    _: &EmitAnnotation,
    tracker: &MemoryConsumptionTracker,
) -> Result<(MinMaxOverTimeIntermediate, bool), Error> {
    min_max_over_time_generate(&MIN_OVER_TIME, step, tracker)
}

fn max_over_time_generate(
    step: &RangeVectorStepData,
    _: &EmitAnnotation,
    tracker: &MemoryConsumptionTracker,
) -> Result<(MinMaxOverTimeIntermediate, bool), Error> {
    min_max_over_time_generate(&MAX_OVER_TIME, step, tracker)
}

fn min_over_time_combine(
    pieces: &[MinMaxOverTimeIntermediate],
    _: i64,
    _: i64,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    let mut min_f = f64::NAN;
    let mut has_float = false;
    let mut has_histogram = false;
    for p in pieces {
        if p.has_float {
            has_float = true;
            if p.f < min_f || min_f.is_nan() {
                min_f = p.f;
            }
        }
        has_histogram |= p.has_histogram;
    }
    if has_float && has_histogram {
        emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
    }
    Ok((min_f, has_float, None))
}

fn max_over_time_combine(
    pieces: &[MinMaxOverTimeIntermediate],
    _: i64,
    _: i64,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    let mut has_float = false;
    let mut has_histogram = false;
    let mut max_f = f64::NAN;
    for p in pieces {
        if p.has_float {
            has_float = true;
            if p.f > max_f || max_f.is_nan() {
                max_f = p.f;
            }
        }
        has_histogram |= p.has_histogram;
    }
    if has_float && has_histogram {
        emit_metric_annotation(emit, new_histogram_ignored_in_mixed_range_info);
    }
    Ok((max_f, has_float, None))
}

fn split_first_over_time(args: SplitOperatorArgs) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        first_over_time_generate,
        first_over_time_combine,
        Arc::new(FirstLastOverTimeCodec),
        first_over_time_definition(),
        Function::FirstOverTime,
    )
}

fn split_last_over_time(args: SplitOperatorArgs) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        last_over_time_generate,
        last_over_time_combine,
        Arc::new(FirstLastOverTimeCodec),
        last_over_time_definition(),
        Function::LastOverTime,
    )
}

fn first_last_over_time_generate(
    def: &FunctionOverRangeVectorDefinition,
    step: &RangeVectorStepData,
    tracker: &MemoryConsumptionTracker,
) -> Result<(FirstLastOverTimeIntermediate, bool), Error> {
    let result = step_func(def, step, &emit_annotation_noop, tracker)?;
    let mut intermediate = FirstLastOverTimeIntermediate {
        f: result.f,
        has_float: result.has_float,
        h: None,
    };
    if !result.has_float {
        intermediate.h = result.h.as_deref().map(to_histogram_proto);
    }
    Ok((intermediate, result.has_float || result.h.is_some()))
}

fn first_over_time_generate(
    step: &RangeVectorStepData,
    _: &EmitAnnotation,
    tracker: &MemoryConsumptionTracker,
) -> Result<(FirstLastOverTimeIntermediate, bool), Error> {
    first_last_over_time_generate(&FIRST_OVER_TIME, step, tracker)
}

fn last_over_time_generate(
    step: &RangeVectorStepData,
    _: &EmitAnnotation,
    tracker: &MemoryConsumptionTracker,
) -> Result<(FirstLastOverTimeIntermediate, bool), Error> {
    first_last_over_time_generate(&LAST_OVER_TIME, step, tracker)
}

fn first_last_piece(
    p: &FirstLastOverTimeIntermediate,
) -> Option<(f64, bool, Option<FloatHistogram>)> {
    if p.has_float {
        return Some((p.f, true, None));
    }
    p.h.as_ref()
        .map(|h| (0.0, false, Some(from_histogram_proto(h))))
}

fn first_over_time_combine(
    pieces: &[FirstLastOverTimeIntermediate],
    _: i64,
    _: i64,
    _: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    Ok(pieces
        .iter()
        .find_map(first_last_piece)
        .unwrap_or((0.0, false, None)))
}

fn last_over_time_combine(
    pieces: &[FirstLastOverTimeIntermediate],
    _: i64,
    _: i64,
    _: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    Ok(pieces
        .iter()
        .rev()
        .find_map(first_last_piece)
        .unwrap_or((0.0, false, None)))
}

fn split_present_over_time(
    args: SplitOperatorArgs,
) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        present_over_time_generate,
        present_over_time_combine,
        Arc::new(PresentOverTimeCodec),
        present_over_time_definition(),
        Function::PresentOverTime,
    )
}

fn present_over_time_generate(
    step: &RangeVectorStepData,
    _: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(PresentOverTimeIntermediate, bool), Error> {
    let present = step.floats.as_ref().is_some_and(|f| f.any())
        || step.histograms.as_ref().is_some_and(|h| h.any());
    Ok((PresentOverTimeIntermediate { present }, present))
}

fn present_over_time_combine(
    pieces: &[PresentOverTimeIntermediate],
    _: i64,
    _: i64,
    _: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    if pieces.iter().any(|p| p.present) {
        return Ok((1.0, true, None));
    }
    Ok((0.0, false, None))
}
