//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/native_histograms.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::{FloatHistogram, HistogramErrorKind, HistogramValidationError};

use super::common::{annotation_generator, InstantVectorSeriesFunction, RangeVectorStepFunction};
use crate::types::annotations::{
    new_mixed_exponential_custom_histograms_warning, Annotation, Error,
};
use crate::types::data::InstantVectorSeriesData;
use crate::types::operator::Error as OperatorError;
use crate::types::pool::{get_fpoint_slice, put_fpoint_slice, put_hpoint_slice};

pub fn histogram_avg(
    data: InstantVectorSeriesData,
    _scalar_args: &[crate::types::data::ScalarData],
    _time_range: crate::types::data::QueryTimeRange,
    tracker: &MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, OperatorError> {
    histogram_reduce(data, tracker, |h| h.sum / h.count)
}

pub fn histogram_count(
    data: InstantVectorSeriesData,
    _scalar_args: &[crate::types::data::ScalarData],
    _time_range: crate::types::data::QueryTimeRange,
    tracker: &MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, OperatorError> {
    histogram_reduce(data, tracker, |h| h.count)
}

pub fn histogram_sum(
    data: InstantVectorSeriesData,
    _scalar_args: &[crate::types::data::ScalarData],
    _time_range: crate::types::data::QueryTimeRange,
    tracker: &MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, OperatorError> {
    histogram_reduce(data, tracker, |h| h.sum)
}

fn histogram_reduce(
    data: InstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
    f: impl Fn(&FloatHistogram) -> f64,
) -> Result<InstantVectorSeriesData, OperatorError> {
    let mut floats = get_fpoint_slice(data.histograms.len(), tracker)?;
    for p in &data.histograms {
        if let Some(h) = &p.h {
            floats.push(crate::types::data::FPoint::new(p.t, f(h)));
        }
    }
    let mut floats_in = data.floats;
    let mut histograms = data.histograms;
    put_fpoint_slice(&mut floats_in, tracker);
    put_hpoint_slice(&mut histograms, tracker);
    Ok(InstantVectorSeriesData {
        floats,
        histograms: Vec::new(),
    })
}

pub fn histogram_stddev_stdvar(is_stddev: bool) -> Arc<InstantVectorSeriesFunction> {
    Arc::new(move |data, _, _, tracker| {
        let mut floats = get_fpoint_slice(data.histograms.len(), tracker)?;
        for p in &data.histograms {
            let Some(h) = &p.h else {
                continue;
            };
            let mean = h.sum / h.count;
            let mut variance = 0.0;
            let mut c_variance = 0.0;
            for bucket in h.all_bucket_iter() {
                if bucket.count == 0.0 {
                    continue;
                }
                let val = if h.uses_custom_buckets() {
                    (bucket.upper + bucket.lower) / 2.0
                } else if bucket.lower <= 0.0 && 0.0 <= bucket.upper {
                    0.0
                } else {
                    let mut val = (bucket.upper * bucket.lower).sqrt();
                    if bucket.upper < 0.0 {
                        val = -val;
                    }
                    val
                };
                let delta = val - mean;
                let (v, c) = crate::floats::kahan_sum_inc(
                    bucket.count * delta * delta,
                    variance,
                    c_variance,
                );
                variance = v;
                c_variance = c;
            }
            variance += c_variance;
            variance /= h.count;
            if is_stddev {
                variance = variance.sqrt();
            }
            floats.push(crate::types::data::FPoint::new(p.t, variance));
        }
        let mut floats_in = data.floats;
        let mut histograms = data.histograms;
        put_fpoint_slice(&mut floats_in, tracker);
        put_hpoint_slice(&mut histograms, tracker);
        Ok(InstantVectorSeriesData {
            floats,
            histograms: Vec::new(),
        })
    })
}

pub fn native_histogram_error_to_annotation(
    err: &HistogramErrorKind,
    emit: &super::common::EmitAnnotation,
) -> Result<(), Error> {
    if *err == HistogramErrorKind::IncompatibleSchema {
        emit(annotation_generator(|metric_name, pos| {
            new_mixed_exponential_custom_histograms_warning(metric_name, pos)
        }));
        return Ok(());
    }
    Err(OperatorError::Message(err.sentinel_message().to_string()))
}

pub fn native_histogram_error_result(
    err: HistogramValidationError,
    emit: &super::common::EmitAnnotation,
) -> Result<(), OperatorError> {
    if err.kind == HistogramErrorKind::IncompatibleSchema {
        emit(annotation_generator(|metric_name, pos| {
            new_mixed_exponential_custom_histograms_warning(metric_name, pos)
        }));
        return Ok(());
    }
    Err(OperatorError::Message(err.to_string()))
}

#[allow(dead_code)]
fn _types(_: Option<Arc<RangeVectorStepFunction>>, _: Option<Annotation>) {}
