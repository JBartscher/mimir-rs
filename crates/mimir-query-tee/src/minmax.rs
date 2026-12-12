//! Ported from github.com/prometheus/prometheus/promql/engine.go (FindMinMaxTime, subqueryTimes)
//! and promql/info.go (infoSelectTimestampAndOffset)

use mimir_promql::{Expr, ValueType};

const NS_PER_MS: i64 = 1_000_000;

fn ms(duration_ns: i64) -> i64 {
    duration_ns / NS_PER_MS
}

fn subquery_times(path: &[Expr]) -> (i64, i64, Option<i64>) {
    let mut offset = 0i64;
    let mut range = 0i64;
    let mut ts: Option<i64> = None;
    for node in path {
        if let Expr::Subquery(sq) = node {
            offset += sq.original_offset_ns;
            range += sq.range_ns;
            if let Some(t) = sq.timestamp {
                offset = sq.original_offset_ns;
                range = sq.range_ns;
                ts = Some(t);
            }
        }
    }
    (offset, range, ts)
}

struct SelectorRef {
    timestamp: Option<i64>,
    offset_ns: i64,
}

impl SelectorRef {
    fn equal(&self, other: &SelectorRef) -> bool {
        match (self.timestamp, other.timestamp) {
            (Some(a), Some(b)) => a - ms(self.offset_ns) == b - ms(other.offset_ns),
            (None, None) => ms(self.offset_ns) == ms(other.offset_ns),
            _ => false,
        }
    }
}

struct InfoScan {
    first: Option<SelectorRef>,
    uniform: bool,
    reference_free: bool,
}

fn info_scan(expr: &Expr, path: &mut Vec<Expr>, scan: &mut InfoScan) -> bool {
    if !matches!(expr.value_type(), ValueType::Vector | ValueType::Matrix) {
        return false;
    }
    if let Expr::VectorSelector(vs) = expr {
        let mut reference = SelectorRef {
            timestamp: vs.timestamp,
            offset_ns: vs.original_offset_ns,
        };
        for node in path.iter().rev() {
            if reference.timestamp.is_some() {
                break;
            }
            if let Expr::Subquery(sq) = node {
                reference.offset_ns += sq.original_offset_ns;
                reference.timestamp = sq.timestamp;
            }
        }
        match &scan.first {
            None => scan.first = Some(reference),
            Some(first) => {
                if !first.equal(&reference) {
                    scan.uniform = false;
                }
            }
        }
        return true;
    }
    path.push(expr.clone());
    if let Expr::Call(call) = expr {
        if call.func.name == "info" {
            let found = call
                .args
                .0
                .first()
                .is_some_and(|arg| info_scan(arg, path, scan));
            path.pop();
            return found;
        }
    }
    let mut has_selector = false;
    for child in expr.children() {
        if info_scan(&child, path, scan) {
            has_selector = true;
        }
    }
    path.pop();
    if !has_selector {
        scan.reference_free = true;
    }
    has_selector
}

fn info_series_select_timestamp_and_offset(expr: &Expr) -> (Option<i64>, i64) {
    let mut scan = InfoScan {
        first: None,
        uniform: true,
        reference_free: false,
    };
    let mut path = Vec::new();
    info_scan(expr, &mut path, &mut scan);
    match scan.first {
        Some(first) if scan.uniform && !scan.reference_free => (first.timestamp, first.offset_ns),
        _ => (None, 0),
    }
}

struct SelectorShape {
    timestamp: Option<i64>,
    original_offset_ns: i64,
    anchored: bool,
    smoothed: bool,
}

fn selector_ranges(
    start_ms: i64,
    end_ms: i64,
    lookback_ns: i64,
    shape: &SelectorShape,
    path: &[Expr],
    eval_range_ns: i64,
) -> (i64, i64) {
    let mut start = start_ms;
    let mut end = end_ms;
    let (subq_offset, subq_range, subq_ts) = subquery_times(path);
    if let Some(ts) = subq_ts {
        start = ts;
        end = ts;
    }
    if let Some(ts) = shape.timestamp {
        start = ts;
        end = ts;
    } else {
        start = start - ms(subq_offset) - ms(subq_range);
        end -= ms(subq_offset);
    }
    if eval_range_ns == 0 {
        start -= ms(lookback_ns) - 1;
        if shape.smoothed {
            end += ms(lookback_ns);
        }
    } else if shape.anchored {
        start -= ms(lookback_ns + eval_range_ns) - 1;
    } else if shape.smoothed {
        start -= ms(lookback_ns + eval_range_ns) - 1;
        end += ms(lookback_ns);
    } else {
        start -= ms(eval_range_ns) - 1;
    }
    start -= ms(shape.original_offset_ns);
    end -= ms(shape.original_offset_ns);
    (start, end)
}

pub fn find_min_max_time(expr: &Expr, start_ms: i64, end_ms: i64, lookback_ns: i64) -> (i64, i64) {
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    let mut eval_range_ns = 0i64;
    mimir_promql::inspect(expr, |node, path| {
        match node {
            Expr::Call(call) if call.func.name == "info" => {
                if let Some(arg) = call.args.0.first() {
                    let (timestamp, offset) = info_series_select_timestamp_and_offset(arg);
                    let (start, end) = selector_ranges(
                        start_ms,
                        end_ms,
                        lookback_ns,
                        &SelectorShape {
                            timestamp,
                            original_offset_ns: offset,
                            anchored: false,
                            smoothed: false,
                        },
                        path,
                        0,
                    );
                    min_ts = min_ts.min(start);
                    max_ts = max_ts.max(end);
                }
            }
            Expr::VectorSelector(vs) => {
                let (start, end) = selector_ranges(
                    start_ms,
                    end_ms,
                    lookback_ns,
                    &SelectorShape {
                        timestamp: vs.timestamp,
                        original_offset_ns: vs.original_offset_ns,
                        anchored: vs.anchored,
                        smoothed: vs.smoothed,
                    },
                    path,
                    eval_range_ns,
                );
                min_ts = min_ts.min(start);
                max_ts = max_ts.max(end);
                eval_range_ns = 0;
            }
            Expr::MatrixSelector(ms) => eval_range_ns = ms.range_ns,
            _ => {}
        }
        Ok(())
    });
    if max_ts == i64::MIN {
        (0, 0)
    } else {
        (min_ts, max_ts)
    }
}
