//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/avg_function.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::streamingpromqlpb::rangevectorsplitting::{
    AvgOverTimeIntermediate, AvgOverTimeIntermediateList,
};
use mimir_tsdb::chunkenc::FloatHistogram;
use prost::Message;

use super::functions::{
    float_points, from_histogram_proto, histogram_points, list_codec,
    native_histogram_error_to_annotation, new_split_operator, to_histogram_proto,
};
use super::operator::SplitOperatorArgs;
use crate::operators::functions::common::{emit_metric_annotation, EmitAnnotation};
use crate::operators::functions::range_vectors::{
    avg_over_time_definition, emit_agg_mismatched, kahan_avg_histograms,
};
use crate::operators::functions::Function;
use crate::types::annotations::new_mixed_floats_histograms_warning;
use crate::types::data::{FPoint, RangeVectorStepData};
use crate::types::{Error, InstantVectorOperator};

list_codec!(
    AvgOverTimeCodec,
    AvgOverTimeIntermediate,
    AvgOverTimeIntermediateList,
    "avg_over_time"
);

pub(super) fn split_avg_over_time(
    args: SplitOperatorArgs,
) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        avg_over_time_generate,
        avg_over_time_combine,
        Arc::new(AvgOverTimeCodec),
        avg_over_time_definition(),
        Function::AvgOverTime,
    )
}

fn avg_over_time_generate(
    step: &RangeVectorStepData,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(AvgOverTimeIntermediate, bool), Error> {
    let (f_head, f_tail) = float_points(step);
    let (h_head, h_tail) = histogram_points(step);
    let have_floats = !f_head.is_empty() || !f_tail.is_empty();
    let have_histograms = !h_head.is_empty() || !h_tail.is_empty();
    if !have_floats && !have_histograms {
        return Ok((AvgOverTimeIntermediate::default(), false));
    }

    let mut result = AvgOverTimeIntermediate::default();
    if have_floats {
        // Track sum, count and compensation, switching to an incremental average on overflow.
        let (sum, compensation, incremental_avg, count, use_incremental_avg) =
            avg_floats(f_head, f_tail);
        result.sum_f = sum;
        result.comp_f = compensation;
        result.incremental_avg = incremental_avg;
        result.count_f = count;
        result.use_incremental_calc = use_incremental_avg;
    }
    if have_histograms {
        match kahan_avg_histograms(h_head, h_tail, emit) {
            Ok((h, comp)) => {
                result.avg_h = Some(to_histogram_proto(&h));
                result.count_h = (h_head.len() + h_tail.len()) as i64;
                result.comp_h = comp.as_ref().map(to_histogram_proto);
            }
            // Schema incompatibility becomes an annotation and an empty result, which combine
            // has to preserve.
            Err(err) => {
                native_histogram_error_to_annotation(err, emit)?;
                result.force_empty_result = true;
            }
        }
    }
    Ok((result, true))
}

fn avg_floats(head: &[FPoint], tail: &[FPoint]) -> (f64, f64, f64, f64, bool) {
    let (mut sum, mut c, mut count) = (0.0, 0.0, 0.0);
    let mut incremental_avg = 0.0;
    let mut use_incremental_calculation = false;
    for p in head.iter().chain(tail) {
        count += 1.0;
        if !use_incremental_calculation {
            let (new_sum, new_c) = crate::floats::kahan_sum_inc(p.f, sum, c);
            if count == 1.0 || !new_sum.is_infinite() {
                // Keep the simple average while there's no overflow, and for the first point to
                // avoid dividing by zero below.
                (sum, c) = (new_sum, new_c);
                continue;
            }
            use_incremental_calculation = true;
            incremental_avg = sum / (count - 1.0);
            c /= count - 1.0;
        }
        if should_update_incremental_avg(incremental_avg, p.f) {
            (incremental_avg, c) = crate::floats::kahan_sum_inc(
                p.f / count - (incremental_avg + c) / count,
                incremental_avg,
                c,
            );
        }
    }
    (sum, c, incremental_avg, count, use_incremental_calculation)
}

fn avg_over_time_combine(
    pieces: &[AvgOverTimeIntermediate],
    _: i64,
    _: i64,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    let (mut sum_f, mut compensation_f, mut count_f, mut incremental_avg_f) = (0.0, 0.0, 0.0, 0.0);
    let mut use_incremental_calculation = false;
    let mut incremental_avg_h: Option<FloatHistogram> = None;
    let mut compensation_h: Option<FloatHistogram> = None;
    let mut count_h = 0.0;
    let mut nhcb_bounds_reconciled_seen = false;

    for p in pieces {
        if p.force_empty_result {
            return Ok((0.0, false, None));
        }

        // Histograms are always combined incrementally with the weighted-average algorithm.
        if let Some(avg_h) = &p.avg_h {
            let h = from_histogram_proto(avg_h);
            match incremental_avg_h.as_mut() {
                None => {
                    incremental_avg_h = Some(h);
                    count_h = p.count_h as f64;
                    compensation_h = p.comp_h.as_ref().map(from_histogram_proto);
                }
                Some(avg) => {
                    let piece_cnt = p.count_h as f64;
                    let total_cnt = count_h + piece_cnt;
                    // avg = avg·(countH/totalCnt) + (piece + pieceComp)·q, with q = pieceCnt/totalCnt:
                    // scaling the accumulator down first keeps intermediate values from overflowing.
                    let q = piece_cnt / total_cnt;
                    let mut piece_avg_part = h;
                    // Avoid double rounding for single-sample pieces.
                    if piece_cnt == 1.0 {
                        piece_avg_part.div(total_cnt);
                    } else {
                        piece_avg_part.mul(q);
                    }
                    avg.mul(count_h / total_cnt);
                    if let Some(comp) = compensation_h.as_mut() {
                        comp.mul(count_h / total_cnt);
                    }
                    match mimir_tsdb::chunkenc::FloatHistogram::kahan_add(
                        avg,
                        &piece_avg_part,
                        compensation_h.take(),
                    ) {
                        Ok((comp, _, reconciled)) => {
                            compensation_h = Some(comp);
                            nhcb_bounds_reconciled_seen |= reconciled;
                        }
                        Err(err) => {
                            native_histogram_error_to_annotation(err, emit)?;
                            return Ok((0.0, false, None));
                        }
                    }
                    // CompH is absent for pieces written before compensations were stored and for
                    // single-sample pieces.
                    if let Some(piece_comp) = &p.comp_h {
                        let mut piece_comp_part = from_histogram_proto(piece_comp);
                        piece_comp_part.mul(q);
                        match mimir_tsdb::chunkenc::FloatHistogram::kahan_add(
                            avg,
                            &piece_comp_part,
                            compensation_h.take(),
                        ) {
                            Ok((comp, _, reconciled)) => {
                                compensation_h = Some(comp);
                                nhcb_bounds_reconciled_seen |= reconciled;
                            }
                            Err(err) => {
                                native_histogram_error_to_annotation(err, emit)?;
                                return Ok((0.0, false, None));
                            }
                        }
                    }
                    count_h = total_cnt;
                }
            }
        }

        // Simple mode Kahan-sums sums and counts across pieces and divides at the end;
        // incremental mode keeps a running average once a partial sum overflows.
        if p.count_f > 0.0 {
            if count_f > 0.0 {
                if p.use_incremental_calc && !use_incremental_calculation {
                    use_incremental_calculation = true;
                    incremental_avg_f = sum_f / count_f;
                    compensation_f /= count_f;
                }
                if !use_incremental_calculation {
                    let (new_sum, new_c) =
                        crate::floats::kahan_sum_inc(p.sum_f, sum_f, compensation_f);
                    let (new_sum, new_c) = crate::floats::kahan_sum_inc(p.comp_f, new_sum, new_c);
                    if new_sum.is_infinite() {
                        use_incremental_calculation = true;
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
                    (incremental_avg_f, compensation_f) = crate::floats::kahan_sum_inc(
                        piece_incremental_avg * q - (incremental_avg_f + compensation_f) * q,
                        incremental_avg_f,
                        compensation_f,
                    );
                    (incremental_avg_f, compensation_f) = crate::floats::kahan_sum_inc(
                        piece_compensation * q,
                        incremental_avg_f,
                        compensation_f,
                    );
                }
                count_f += p.count_f;
            } else {
                sum_f = p.sum_f;
                compensation_f = p.comp_f;
                count_f = p.count_f;
                incremental_avg_f = p.incremental_avg;
                use_incremental_calculation = p.use_incremental_calc;
            }
        }
    }

    if count_f > 0.0 && incremental_avg_h.is_some() {
        emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
        return Ok((0.0, false, None));
    }
    if nhcb_bounds_reconciled_seen {
        emit_agg_mismatched(emit);
    }
    if count_f > 0.0 {
        if use_incremental_calculation {
            return Ok((incremental_avg_f + compensation_f, true, None));
        }
        return Ok(((sum_f + compensation_f) / count_f, true, None));
    }
    if let Some(mut avg) = incremental_avg_h {
        if let Some(comp) = &compensation_h {
            mimir_tsdb::chunkenc::FloatHistogram::add(&mut avg, comp)?;
        }
        return Ok((0.0, false, Some(avg)));
    }
    Ok((0.0, false, None))
}

/// Go `shouldUpdateIncrementalAvg`: once the running average is infinite, only a point of the
/// opposite infinity or NaN can change it.
fn should_update_incremental_avg(running_avg: f64, next_point: f64) -> bool {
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
