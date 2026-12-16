//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/math.go.

use std::sync::Arc;

use super::common::{float_transformation_drop_histograms_func, InstantVectorSeriesFunction};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, ScalarData};
use crate::types::operator::Error;
use crate::types::pool::put_hpoint_slice;
use mimir_common::math_util;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

macro_rules! float_transform {
    ($name:ident, $f:expr) => {
        pub fn $name() -> Arc<InstantVectorSeriesFunction> {
            float_transformation_drop_histograms_func($f)
        }
    };
}

float_transform!(abs, f64::abs);
float_transform!(acos, math_util::acos);
float_transform!(acosh, math_util::acosh);
float_transform!(asin, math_util::asin);
float_transform!(asinh, math_util::asinh);
float_transform!(atan, math_util::atan);
float_transform!(atanh, math_util::atanh);
float_transform!(ceil, f64::ceil);
float_transform!(cos, math_util::cos);
float_transform!(cosh, math_util::cosh);
float_transform!(exp, math_util::exp);
float_transform!(floor, f64::floor);
float_transform!(ln, math_util::log);
float_transform!(log10, math_util::log10);
float_transform!(log2, math_util::log2);
float_transform!(sin, math_util::sin);
float_transform!(sinh, math_util::sinh);
float_transform!(sqrt, f64::sqrt);
float_transform!(tan, math_util::tan);
float_transform!(tanh, math_util::tanh);
float_transform!(deg, |f: f64| f * math_util::DEG_PER_RAD);
float_transform!(rad, |f: f64| f * math_util::RAD_PER_DEG);

pub fn sgn() -> Arc<InstantVectorSeriesFunction> {
    float_transformation_drop_histograms_func(|f| {
        if f < 0.0 {
            -1.0
        } else if f > 0.0 {
            1.0
        } else {
            f
        }
    })
}

pub fn unary_negation(
    mut data: InstantVectorSeriesData,
    _scalar_args: &[ScalarData],
    _time_range: QueryTimeRange,
    _tracker: &MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, Error> {
    for p in &mut data.floats {
        p.f = -p.f;
    }
    for p in &mut data.histograms {
        if let Some(h) = &mut p.h {
            let mut copy = (**h).clone();
            copy.mul(-1.0);
            *h = Arc::new(copy);
        }
    }
    Ok(data)
}

use mimir_common::math_util::{builtin_max as go_max, builtin_min as go_min};

pub fn clamp(
    mut data: InstantVectorSeriesData,
    scalar_args: &[ScalarData],
    time_range: QueryTimeRange,
    tracker: &MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, Error> {
    let min_arg = scalar_args.first();
    let max_arg = scalar_args.get(1);
    let mut output_idx = 0;
    if let (Some(min_arg), Some(max_arg)) = (min_arg, max_arg) {
        for i in 0..data.floats.len() {
            let p = data.floats[i];
            let idx = time_range.point_index(p.t) as usize;
            let min_val = min_arg.samples.get(idx).map(|p| p.f).unwrap_or(f64::NAN);
            let max_val = max_arg.samples.get(idx).map(|p| p.f).unwrap_or(f64::NAN);
            if max_val < min_val {
                continue;
            }
            data.floats[output_idx].t = p.t;
            data.floats[output_idx].f = go_max(min_val, go_min(max_val, p.f));
            output_idx += 1;
        }
        data.floats.truncate(output_idx);
    }
    put_hpoint_slice(&mut data.histograms, tracker);
    Ok(data)
}

pub fn clamp_min_max(is_min: bool) -> Arc<InstantVectorSeriesFunction> {
    Arc::new(move |mut data, scalar_args, time_range, tracker| {
        let clamp_to = scalar_args.first();
        if let Some(clamp_to) = clamp_to {
            for p in &mut data.floats {
                let idx = time_range.point_index(p.t) as usize;
                let val = clamp_to.samples.get(idx).map(|p| p.f).unwrap_or(f64::NAN);
                p.f = if is_min {
                    go_max(val, p.f)
                } else {
                    go_min(val, p.f)
                };
            }
        }
        put_hpoint_slice(&mut data.histograms, tracker);
        Ok(data)
    })
}

pub fn round(
    mut data: InstantVectorSeriesData,
    scalar_args: &[ScalarData],
    time_range: QueryTimeRange,
    tracker: &MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, Error> {
    let to_nearest = scalar_args.first();
    if let Some(to_nearest) = to_nearest {
        for p in &mut data.floats {
            let idx = time_range.point_index(p.t) as usize;
            let inverse = 1.0 / to_nearest.samples.get(idx).map(|p| p.f).unwrap_or(f64::NAN);
            p.f = (p.f * inverse + 0.5).floor() / inverse;
        }
    }
    put_hpoint_slice(&mut data.histograms, tracker);
    Ok(data)
}
