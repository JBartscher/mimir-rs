//! Result comparison helpers.

use super::*;

fn almost_equal(a: f64, b: f64) -> bool {
    let a_stale = a.to_bits() == STALE_NAN_BITS;
    let b_stale = b.to_bits() == STALE_NAN_BITS;
    if a_stale || b_stale {
        return a_stale && b_stale;
    }
    if a.is_nan() && b.is_nan() {
        return true;
    }
    if a == b {
        return true;
    }
    let abs_sum = a.abs() + b.abs();
    let diff = (a - b).abs();
    if a == 0.0 || b == 0.0 || abs_sum < MIN_NORMAL {
        return diff < EPSILON * MIN_NORMAL;
    }
    diff / abs_sum.min(f64::MAX) < EPSILON
}

fn spans_match(
    a: &[mimir_tsdb::chunkenc::HistogramSpan],
    b: &[mimir_tsdb::chunkenc::HistogramSpan],
) -> bool {
    let normalize = |spans: &[mimir_tsdb::chunkenc::HistogramSpan]| {
        let mut out: Vec<(i32, u32)> = Vec::new();
        for span in spans {
            if span.length == 0 {
                if let Some(last) = out.last_mut() {
                    last.0 += span.offset;
                }
            } else {
                out.push((span.offset, span.length));
            }
        }
        out.retain(|s| s.1 > 0);
        out
    };
    if a.is_empty() && b.is_empty() {
        return true;
    }
    normalize(a) == normalize(b)
}

fn float_buckets_match(a: &[f64], b: &[f64]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| almost_equal(*x, *y))
}

fn compare_hist(
    exp: &mimir_tsdb::chunkenc::FloatHistogram,
    cur: &mimir_tsdb::chunkenc::FloatHistogram,
    hint_set: bool,
) -> bool {
    let mut exp = exp.copy();
    let mut cur = cur.copy();
    exp.compact(0);
    cur.compact(0);
    let (exp, cur) = (&exp, &cur);
    if exp.schema != cur.schema
        || !almost_equal(exp.count, cur.count)
        || !almost_equal(exp.sum, cur.sum)
    {
        return false;
    }
    if exp.uses_custom_buckets()
        && !mimir_tsdb::chunkenc::histogram_model::custom_bucket_bounds_match(
            &exp.custom_values,
            &cur.custom_values,
        )
    {
        return false;
    }
    if exp.zero_threshold != cur.zero_threshold || !almost_equal(exp.zero_count, cur.zero_count) {
        return false;
    }
    if !spans_match(&exp.negative_spans, &cur.negative_spans)
        || !float_buckets_match(&exp.negative_buckets, &cur.negative_buckets)
        || !spans_match(&exp.positive_spans, &cur.positive_spans)
        || !float_buckets_match(&exp.positive_buckets, &cur.positive_buckets)
    {
        return false;
    }
    if hint_set && exp.counter_reset_hint != cur.counter_reset_hint {
        if std::env::var("DEBUG_CMP").is_ok() {
            eprintln!(
                "HINT MISMATCH exp={:?} cur={:?}",
                exp.counter_reset_hint, cur.counter_reset_hint
            );
        }
        return false;
    }
    if std::env::var("DEBUG_CMP").is_ok() {
        eprintln!("CMP exp={{schema:{} count:{} sum:{} zt:{} zc:{} ps:{:?}/{:?} ns:{:?}/{:?} hint:{:?}}} cur={{schema:{} count:{} sum:{} zt:{} zc:{} ps:{:?}/{:?} ns:{:?}/{:?} hint:{:?}}}", exp.schema, exp.count, exp.sum, exp.zero_threshold, exp.zero_count, exp.positive_spans, exp.positive_buckets, exp.negative_spans, exp.negative_buckets, exp.counter_reset_hint, cur.schema, cur.count, cur.sum, cur.zero_threshold, cur.zero_count, cur.positive_spans, cur.positive_buckets, cur.negative_spans, cur.negative_buckets, cur.counter_reset_hint);
    }
    true
}

fn format_go_g(v: f64) -> String {
    mimir_promql::engine::value::format_go_float(v)
}

fn histogram_test_expression(h: &mimir_tsdb::chunkenc::FloatHistogram) -> String {
    let mut m = h.copy();
    m.compact(usize::MAX);
    let mut res = Vec::new();
    if m.schema != 0 {
        res.push(format!("schema:{}", m.schema));
    }
    if m.count != 0.0 {
        res.push(format!("count:{}", format_go_g(m.count)));
    }
    if m.sum != 0.0 {
        res.push(format!("sum:{}", format_go_g(m.sum)));
    }
    if m.zero_count != 0.0 {
        res.push(format!("z_bucket:{}", format_go_g(m.zero_count)));
    }
    if m.zero_threshold != 0.0 {
        res.push(format!("z_bucket_w:{}", format_go_g(m.zero_threshold)));
    }
    if m.uses_custom_buckets() {
        let values: Vec<String> = m.custom_values.iter().map(|v| format_go_g(*v)).collect();
        res.push(format!("custom_values:[{}]", values.join(" ")));
    }
    match m.counter_reset_hint {
        mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset => {}
        mimir_tsdb::chunkenc::CounterResetHint::CounterReset => {
            res.push("counter_reset_hint:reset".to_string())
        }
        mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset => {
            res.push("counter_reset_hint:not_reset".to_string())
        }
        mimir_tsdb::chunkenc::CounterResetHint::GaugeType => {
            res.push("counter_reset_hint:gauge".to_string())
        }
    }
    if !m.positive_buckets.is_empty() {
        let buckets: Vec<String> = m.positive_buckets.iter().map(|b| format_go_g(*b)).collect();
        res.push(format!("buckets:[{}]", buckets.join(" ")));
    }
    if let Some(span) = m.positive_spans.first() {
        if span.offset != 0 {
            res.push(format!("offset:{}", span.offset));
        }
    }
    if !m.negative_buckets.is_empty() {
        let buckets: Vec<String> = m.negative_buckets.iter().map(|b| format_go_g(*b)).collect();
        res.push(format!("n_buckets:[{}]", buckets.join(" ")));
    }
    if let Some(span) = m.negative_spans.first() {
        if span.offset != 0 {
            res.push(format!("n_offset:{}", span.offset));
        }
    }
    format!("{{{{{}}}}}", res.join(" "))
}

pub(super) fn compare_result(cmd: &EvalCommand, value: &Value) -> Result<(), String> {
    match value {
        Value::Matrix(m) => {
            if cmd.expect_scalar {
                return Err("expected scalar result, got matrix".to_string());
            }
            let mut seen = HashMap::new();
            for s in m {
                let hash = s.metric.hash();
                let exp = cmd
                    .expected
                    .iter()
                    .find(|e| e.metric.hash() == hash)
                    .ok_or_else(|| format!("unexpected metric {} in result", s.metric))?;
                seen.insert(hash, true);
                let mut ef = Vec::new();
                let mut eh = Vec::new();
                for (i, e) in exp.vals.iter().enumerate() {
                    let ts = cmd.start_ms + i as i64 * cmd.step_ms;
                    if ts > cmd.end_ms {
                        return Err(format!(
                            "expected {} points for {}, but query time range cannot return this many points",
                            exp.vals.len(),
                            exp.metric
                        ));
                    }
                    if let Some(h) = &e.histogram {
                        eh.push((ts, parser_hist_to_tsdb(h), e.counter_reset_hint_set));
                    } else if !e.omitted {
                        ef.push(FPoint { t: ts, f: e.value });
                    }
                }
                if ef.len() != s.floats.len() || eh.len() != s.histograms.len() {
                    return Err(format!(
                        "expected {} float and {} histogram points for {}, got {} and {}",
                        ef.len(),
                        eh.len(),
                        exp.metric,
                        s.floats.len(),
                        s.histograms.len()
                    ));
                }
                for (e, a) in ef.iter().zip(&s.floats) {
                    if e.t != a.t || !almost_equal(e.f, a.f) {
                        return Err(format!(
                            "expected float value at index t={} for {} to be {}, got {}",
                            e.t,
                            exp.metric,
                            format_go_g(e.f),
                            format_go_g(a.f)
                        ));
                    }
                }
                for ((t, h, hint_set), a) in eh.iter().zip(&s.histograms) {
                    if *t != a.t || !compare_hist(h, &a.h, *hint_set) {
                        return Err(format!(
                            "expected histogram {} for {}, got {}",
                            histogram_test_expression(h),
                            exp.metric,
                            histogram_test_expression(&a.h)
                        ));
                    }
                }
            }
            for exp in &cmd.expected {
                if !seen.contains_key(&exp.metric.hash()) {
                    return Err(format!("expected metric {} not found", exp.metric));
                }
            }
        }
        Value::Vector(v) => {
            if cmd.expect_scalar {
                return Err("expected scalar result, got vector".to_string());
            }
            let mut seen = HashMap::new();
            for (idx, sample) in v.iter().enumerate() {
                let exp = cmd
                    .expected
                    .iter()
                    .find(|e| e.metric.hash() == sample.metric.hash())
                    .ok_or_else(|| {
                        if let Some(h) = &sample.h {
                            format!(
                                "unexpected metric {} in result, has value {}",
                                sample.metric,
                                histogram_test_expression(h)
                            )
                        } else {
                            format!(
                                "unexpected metric {} in result, has value {}",
                                sample.metric,
                                format_go_g(sample.f)
                            )
                        }
                    })?;
                if cmd.is_ordered() && exp.pos != idx + 1 {
                    return Err(format!(
                        "expected {} at position {}, was at {}",
                        sample.metric,
                        exp.pos,
                        idx + 1
                    ));
                }
                let e = exp.vals.first().ok_or("missing expected value")?;
                if let Some(h) = &sample.h {
                    let eh = e.histogram.as_ref().ok_or_else(|| {
                        format!("expected float for {}, got histogram", exp.metric)
                    })?;
                    if !compare_hist(&parser_hist_to_tsdb(eh), h, e.counter_reset_hint_set) {
                        return Err(format!("histogram mismatch for {}", exp.metric));
                    }
                } else if e.histogram.is_some() {
                    return Err(format!("expected histogram for {}, got float", exp.metric));
                } else if !almost_equal(e.value, sample.f) {
                    return Err(format!(
                        "expected {} for {}, got {}",
                        format_go_g(e.value),
                        exp.metric,
                        format_go_g(sample.f)
                    ));
                }
                seen.insert(sample.metric.hash(), true);
            }
            for exp in &cmd.expected {
                if !seen.contains_key(&exp.metric.hash()) {
                    return Err(format!("expected metric {} not found", exp.metric));
                }
            }
        }
        Value::Scalar(s) => {
            let e = cmd
                .expected_scalar
                .as_ref()
                .ok_or("expected scalar result")?;
            if e.histogram.is_some() || !almost_equal(e.value, s.v) {
                return Err(format!(
                    "expected scalar {}, got {}",
                    format_go_g(e.value),
                    format_go_g(s.v)
                ));
            }
        }
        Value::String(s) => {
            let expected = cmd.expected_string.as_deref().unwrap_or("");
            if expected != s.v {
                return Err(format!("expected string {expected:?}, got {:?}", s.v));
            }
        }
    }
    Ok(())
}
