//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/function_registry.go
//! and the scalar combine helpers in functions.go, avg_function.go and rate_functions.go.

use crate::optimize::plan::kinds::Function;

pub const SPLIT_FUNCTIONS: &[Function] = &[
    Function::SUM_OVER_TIME,
    Function::COUNT_OVER_TIME,
    Function::MIN_OVER_TIME,
    Function::MAX_OVER_TIME,
    Function::RATE,
    Function::INCREASE,
    Function::FIRST_OVER_TIME,
    Function::LAST_OVER_TIME,
    Function::AVG_OVER_TIME,
    Function::PRESENT_OVER_TIME,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitFunction {
    SumOverTime,
    CountOverTime,
    MinOverTime,
    MaxOverTime,
    Rate,
    Increase,
    FirstOverTime,
    LastOverTime,
    AvgOverTime,
    PresentOverTime,
}

pub fn split_function(function: Function) -> Option<SplitFunction> {
    match function {
        Function::SUM_OVER_TIME => Some(SplitFunction::SumOverTime),
        Function::COUNT_OVER_TIME => Some(SplitFunction::CountOverTime),
        Function::MIN_OVER_TIME => Some(SplitFunction::MinOverTime),
        Function::MAX_OVER_TIME => Some(SplitFunction::MaxOverTime),
        Function::RATE => Some(SplitFunction::Rate),
        Function::INCREASE => Some(SplitFunction::Increase),
        Function::FIRST_OVER_TIME => Some(SplitFunction::FirstOverTime),
        Function::LAST_OVER_TIME => Some(SplitFunction::LastOverTime),
        Function::AVG_OVER_TIME => Some(SplitFunction::AvgOverTime),
        Function::PRESENT_OVER_TIME => Some(SplitFunction::PresentOverTime),
        _ => None,
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FloatSample {
    pub timestamp_ms: i64,
    pub value: f64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RateIntermediate {
    pub first_sample: Option<FloatSample>,
    pub last_sample: Option<FloatSample>,
    pub delta: f64,
    pub sample_count: i64,
    pub is_histogram: bool,
    pub force_empty_result: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SumOverTimeIntermediate {
    pub sum_f: f64,
    pub sum_c: f64,
    pub has_float: bool,
    pub force_empty_result: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CountOverTimeIntermediate {
    pub f: f64,
    pub has_float: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MinMaxOverTimeIntermediate {
    pub f: f64,
    pub has_float: bool,
    pub has_histogram: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FirstLastOverTimeIntermediate {
    pub f: f64,
    pub has_float: bool,
    pub has_value: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PresentOverTimeIntermediate {
    pub present: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct AvgOverTimeIntermediate {
    pub sum_f: f64,
    pub comp_f: f64,
    pub incremental_avg: f64,
    pub count_f: f64,
    pub use_incremental_calc: bool,
    pub count_h: i64,
    pub force_empty_result: bool,
    pub has_float: bool,
    pub has_histogram: bool,
}

pub fn kahan_sum_inc(value: f64, sum: f64, compensation: f64) -> (f64, f64) {
    let t = sum + value;
    let c = if is_inf(t) {
        0.0
    } else if sum.abs() >= value.abs() {
        compensation + ((sum - t) + value)
    } else {
        compensation + ((value - t) + sum)
    };
    (t, c)
}

fn is_inf(f: f64) -> bool {
    f > f64::MAX || f < -f64::MAX
}

pub fn avg_floats(points: &[crate::types::data::FPoint]) -> (f64, f64, f64, f64, bool) {
    let mut sum = 0.0;
    let mut c = 0.0;
    let mut count = 0.0;
    let mut incremental_avg = 0.0;
    let mut use_incremental = false;
    for p in points {
        count += 1.0;
        if !use_incremental {
            let (new_sum, new_c) = kahan_sum_inc(p.f, sum, c);
            if count == 1.0 || !new_sum.is_infinite() {
                sum = new_sum;
                c = new_c;
                continue;
            }
            use_incremental = true;
            incremental_avg = sum / (count - 1.0);
            c /= count - 1.0;
        }
        if should_update_incremental_avg(incremental_avg, p.f) {
            let (new_avg, new_c) = kahan_sum_inc(
                p.f / count - (incremental_avg + c) / count,
                incremental_avg,
                c,
            );
            incremental_avg = new_avg;
            c = new_c;
        }
    }
    (sum, c, incremental_avg, count, use_incremental)
}

pub fn avg_over_time_combine_floats(pieces: &[AvgOverTimeIntermediate]) -> (f64, bool) {
    let mut sum_f = 0.0;
    let mut compensation_f = 0.0;
    let mut count_f = 0.0;
    let mut incremental_avg_f = 0.0;
    let mut use_incremental = false;

    for p in pieces {
        if p.force_empty_result {
            return (0.0, false);
        }
        if p.count_f <= 0.0 {
            continue;
        }
        if count_f > 0.0 {
            if p.use_incremental_calc && !use_incremental {
                use_incremental = true;
                incremental_avg_f = sum_f / count_f;
                compensation_f /= count_f;
            }
            if !use_incremental {
                let (new_sum, new_c) = kahan_sum_inc(p.sum_f, sum_f, compensation_f);
                let (new_sum, new_c) = kahan_sum_inc(p.comp_f, new_sum, new_c);
                if new_sum.is_infinite() {
                    use_incremental = true;
                    incremental_avg_f = sum_f / count_f;
                    compensation_f /= count_f;
                } else {
                    sum_f = new_sum;
                    compensation_f = new_c;
                    count_f += p.count_f;
                    continue;
                }
            }
            let mut piece_incremental_avg = p.incremental_avg;
            let mut piece_compensation = p.comp_f;
            if !p.use_incremental_calc {
                piece_incremental_avg = p.sum_f / p.count_f;
                piece_compensation = p.comp_f / p.count_f;
            }
            if should_update_incremental_avg(incremental_avg_f, piece_incremental_avg) {
                let q = p.count_f / (count_f + p.count_f);
                let (new_avg, new_c) = kahan_sum_inc(
                    piece_incremental_avg * q - (incremental_avg_f + compensation_f) * q,
                    incremental_avg_f,
                    compensation_f,
                );
                let (new_avg, new_c) = kahan_sum_inc(piece_compensation * q, new_avg, new_c);
                incremental_avg_f = new_avg;
                compensation_f = new_c;
            }
            count_f += p.count_f;
        } else {
            sum_f = p.sum_f;
            compensation_f = p.comp_f;
            count_f = p.count_f;
            incremental_avg_f = p.incremental_avg;
            use_incremental = p.use_incremental_calc;
        }
    }

    if count_f <= 0.0 {
        return (0.0, false);
    }
    if use_incremental {
        (incremental_avg_f + compensation_f, true)
    } else {
        ((sum_f + compensation_f) / count_f, true)
    }
}

pub fn should_update_incremental_avg(running_avg: f64, next_point: f64) -> bool {
    if running_avg.is_infinite() {
        if next_point.is_infinite() && (running_avg > 0.0) == (next_point > 0.0) {
            return false;
        }
        if !next_point.is_infinite() && !next_point.is_nan() {
            return false;
        }
    }
    true
}

pub fn rate_combine_float(
    splits: &[RateIntermediate],
    range_start: i64,
    range_end: i64,
    is_rate: bool,
) -> (f64, bool) {
    let mut start_idx = None;
    for (idx, split) in splits.iter().enumerate() {
        if split.sample_count > 0 {
            start_idx = Some(idx);
            break;
        }
    }
    let Some(start_idx) = start_idx else {
        return (0.0, false);
    };

    let first_piece = &splits[start_idx];
    let Some(first_sample) = first_piece.first_sample.as_ref() else {
        return (0.0, false);
    };
    let Some(mut last_sample) = first_piece.last_sample.clone() else {
        return (0.0, false);
    };
    let mut total_delta = first_piece.delta;
    let mut total_count = first_piece.sample_count;
    let mut last_split_idx = start_idx;

    for (idx, split) in splits.iter().enumerate().skip(start_idx + 1) {
        if split.sample_count == 0 {
            continue;
        }
        let Some(first) = split.first_sample.as_ref() else {
            continue;
        };
        let Some(last) = split.last_sample.as_ref() else {
            continue;
        };
        let previous_last = splits[last_split_idx]
            .last_sample
            .as_ref()
            .map(|s| s.value)
            .unwrap_or(0.0);
        if first.value < previous_last {
            total_delta += first.value;
        } else {
            total_delta += first.value - previous_last;
        }
        total_delta += split.delta;
        total_count += split.sample_count;
        last_sample = last.clone();
        last_split_idx = idx;
    }

    if total_count < 2 {
        return (0.0, false);
    }

    let range_seconds = (range_end - range_start) as f64 / 1000.0;
    let result = calculate_float_rate(
        true,
        is_rate,
        range_start,
        range_end,
        range_seconds,
        first_sample.timestamp_ms,
        first_sample.value,
        last_sample.timestamp_ms,
        last_sample.value,
        total_delta,
        total_count,
        false,
    );
    (result, true)
}

#[allow(clippy::too_many_arguments)]
pub fn calculate_float_rate(
    is_counter: bool,
    is_rate: bool,
    range_start: i64,
    range_end: i64,
    range_seconds: f64,
    first_t: i64,
    first_value: f64,
    last_t: i64,
    _last_value: f64,
    delta: f64,
    sample_count: i64,
    smoothed_or_anchored: bool,
) -> f64 {
    if smoothed_or_anchored {
        return if is_rate {
            delta / range_seconds
        } else {
            delta
        };
    }

    let mut duration_to_start = (first_t - range_start) as f64 / 1000.0;
    let mut duration_to_end = (range_end - last_t) as f64 / 1000.0;
    let sampled_interval = (last_t - first_t) as f64 / 1000.0;
    let average_duration_between_samples = sampled_interval / (sample_count - 1) as f64;
    let extrapolation_threshold = average_duration_between_samples * 1.1;

    if duration_to_start >= extrapolation_threshold {
        duration_to_start = average_duration_between_samples / 2.0;
    }

    if is_counter && delta > 0.0 && first_value >= 0.0 {
        let duration_to_zero = sampled_interval * (first_value / delta);
        if duration_to_zero < duration_to_start {
            duration_to_start = duration_to_zero;
        }
    }

    if duration_to_end >= extrapolation_threshold {
        duration_to_end = average_duration_between_samples / 2.0;
    }

    let mut factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    if is_rate {
        factor /= range_seconds;
    }
    delta * factor
}
