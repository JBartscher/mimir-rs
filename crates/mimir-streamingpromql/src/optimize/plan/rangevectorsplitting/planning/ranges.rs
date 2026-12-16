//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/ranges.go
//! and the `Range` type in model.go.

use std::time::Duration;

use crate::planning::RangeParams;
use crate::types::QueryTimeRange;

/// A split range: `start` is exclusive, `end` is inclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub start: i64,
    pub end: i64,
    pub cacheable: bool,
}

/// Go `queryTimeRangeForSplit`: a single range is evaluated as an instant query, multiple ranges
/// as a range query with one step per split range.
pub fn query_time_range_for_split(
    start: i64,
    end: i64,
    step: i64,
) -> (QueryTimeRange, RangeParams) {
    let override_range_params = RangeParams {
        is_set: true,
        range: Duration::from_millis(step.max(0) as u64),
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

/// Go `calculateInnerTimeRange`.
pub fn calculate_inner_time_range(eval_time: i64, time_params: &RangeParams) -> (i64, i64) {
    let mut end_ts = eval_time;
    if time_params.has_timestamp {
        end_ts = time_params.timestamp_ms;
    }
    end_ts -= time_params.offset_ms;
    let start_ts = end_ts - duration_ms(time_params.range);
    (start_ts, end_ts)
}

pub type CacheabilityChecker<'a> = dyn Fn(Range) -> Result<bool, String> + 'a;

/// Go `newOOOCacheabilityChecker`.
pub fn new_ooo_cacheability_checker(ooo_threshold: i64) -> impl Fn(Range) -> Result<bool, String> {
    move |r: Range| Ok(ooo_threshold <= 0 || r.end < ooo_threshold)
}

/// Go `computeSplitRanges`.
pub fn compute_split_ranges(
    start_ts: i64,
    end_ts: i64,
    split_interval: Duration,
    is_cacheable: &CacheabilityChecker<'_>,
) -> Result<Vec<Range>, String> {
    let split_interval_ms = duration_ms(split_interval);
    let aligned_start = compute_block_aligned_start(start_ts, split_interval);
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
        let split_range = Range {
            start: split_start,
            end: split_start + split_interval_ms,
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
        split_start += split_interval_ms;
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

/// Go `computeBlockAlignedStart`: split boundaries are shifted by -1ms to line up with TSDB blocks.
pub fn compute_block_aligned_start(start_ts: i64, split_interval: Duration) -> i64 {
    let split_interval_ms = duration_ms(split_interval);
    let mut aligned_start = (start_ts / split_interval_ms) * split_interval_ms - 1;
    if aligned_start < start_ts {
        aligned_start += split_interval_ms;
    }
    aligned_start
}

fn duration_ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}
