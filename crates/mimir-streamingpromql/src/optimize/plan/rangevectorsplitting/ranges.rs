//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/ranges.go
//! and model.go.

use crate::optimize::plan::model::RangeParams;
use crate::types::data::QueryTimeRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    /// Exclusive.
    pub start: i64,
    /// Inclusive.
    pub end: i64,
    pub cacheable: bool,
}

pub type CacheabilityChecker = dyn Fn(Range) -> Result<bool, String>;

pub fn new_ooo_cacheability_checker(ooo_threshold: i64) -> impl Fn(Range) -> Result<bool, String> {
    move |r: Range| Ok(ooo_threshold <= 0 || r.end < ooo_threshold)
}

pub fn calculate_inner_time_range(eval_time: i64, time_params: &RangeParams) -> (i64, i64) {
    let mut end_t = if time_params.has_timestamp {
        time_params.timestamp_ms
    } else {
        eval_time
    };
    end_t -= time_params.offset_ms;
    let start_t = end_t - time_params.range_ms;
    (start_t, end_t)
}

pub fn compute_block_aligned_start(start_ts: i64, split_interval_ms: i64) -> i64 {
    let mut aligned_start = (start_ts / split_interval_ms) * split_interval_ms - 1;
    if aligned_start < start_ts {
        aligned_start += split_interval_ms;
    }
    aligned_start
}

pub fn compute_split_ranges(
    start_ts: i64,
    end_ts: i64,
    split_interval_ms: i64,
    is_cacheable: &CacheabilityChecker,
) -> Result<Vec<Range>, String> {
    let aligned_start = compute_block_aligned_start(start_ts, split_interval_ms);
    let mut ranges = Vec::new();

    if aligned_start >= end_ts {
        return Ok(vec![Range {
            start: start_ts,
            end: end_ts,
            cacheable: false,
        }]);
    }

    if start_ts < aligned_start {
        let head = Range {
            start: start_ts,
            end: aligned_start,
            cacheable: false,
        };
        if !is_cacheable(head)? {
            return Ok(vec![Range {
                start: start_ts,
                end: end_ts,
                cacheable: false,
            }]);
        }
        ranges.push(head);
    }

    let mut split_start = aligned_start;
    while split_start + split_interval_ms <= end_ts {
        let split_end = split_start + split_interval_ms;
        let split_range = Range {
            start: split_start,
            end: split_end,
            cacheable: true,
        };
        if !is_cacheable(split_range)? {
            ranges.push(Range {
                start: split_start,
                end: end_ts,
                cacheable: false,
            });
            return Ok(ranges);
        }
        ranges.push(split_range);
        split_start = split_end;
    }

    if split_start < end_ts {
        ranges.push(Range {
            start: split_start,
            end: end_ts,
            cacheable: false,
        });
    }

    Ok(ranges)
}

/// queryTimeRangeForSplit: a single range is evaluated as an instant query, multiple as a
/// range query with one step per split range.
pub fn query_time_range_for_split(
    start: i64,
    end: i64,
    step: i64,
) -> (QueryTimeRange, RangeParams) {
    let override_range_params = RangeParams {
        is_set: true,
        range_ms: step,
        offset_ms: 0,
        has_timestamp: false,
        timestamp_ms: 0,
    };
    let split_time_range = if start + step == end {
        QueryTimeRange::new_instant(end)
    } else {
        QueryTimeRange::new_range(start + step, end, step)
    };
    (split_time_range, override_range_params)
}
