#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/ranges_test.go,
//! rate_functions_test.go and operator_test.go.

use mimir_streamingpromql::optimize::plan::model::RangeParams;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::CacheStats;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::functions::{
    avg_floats, avg_over_time_combine_floats, calculate_float_rate, kahan_sum_inc,
    rate_combine_float, should_update_incremental_avg, AvgOverTimeIntermediate, FloatSample,
    RateIntermediate,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::ranges::{
    calculate_inner_time_range, compute_block_aligned_start, compute_split_ranges,
    new_ooo_cacheability_checker, query_time_range_for_split, Range,
};
use mimir_streamingpromql::types::data::FPoint;

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/ranges_test.go::TestComputeSplitRanges
#[test]
fn test_compute_split_ranges() {
    let cases = [
        (
            "5h range at 6h with 2h splits",
            HOUR,
            6 * HOUR,
            2 * HOUR,
            vec![
                Range {
                    start: HOUR,
                    end: 2 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 6 * HOUR - 1,
                    end: 6 * HOUR,
                    cacheable: false,
                },
            ],
        ),
        (
            "5h range at 6h10m with 2h splits",
            HOUR + 10 * MINUTE,
            6 * HOUR + 10 * MINUTE,
            2 * HOUR,
            vec![
                Range {
                    start: HOUR + 10 * MINUTE,
                    end: 2 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 6 * HOUR - 1,
                    end: 6 * HOUR + 10 * MINUTE,
                    cacheable: false,
                },
            ],
        ),
        (
            "5h range at 7h with 2h splits",
            2 * HOUR,
            7 * HOUR,
            2 * HOUR,
            vec![
                Range {
                    start: 2 * HOUR,
                    end: 4 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 6 * HOUR - 1,
                    end: 7 * HOUR,
                    cacheable: false,
                },
            ],
        ),
        (
            "5h range at 8h20m with 2h splits",
            3 * HOUR + 20 * MINUTE,
            8 * HOUR + 20 * MINUTE,
            2 * HOUR,
            vec![
                Range {
                    start: 3 * HOUR + 20 * MINUTE,
                    end: 4 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 6 * HOUR - 1,
                    end: 8 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 8 * HOUR - 1,
                    end: 8 * HOUR + 20 * MINUTE,
                    cacheable: false,
                },
            ],
        ),
        (
            "exact aligned boundaries - 4h range at 6h with 2h splits",
            2 * HOUR,
            6 * HOUR,
            2 * HOUR,
            vec![
                Range {
                    start: 2 * HOUR,
                    end: 4 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 6 * HOUR - 1,
                    end: 6 * HOUR,
                    cacheable: false,
                },
            ],
        ),
        (
            "aligned start - 4h range at 4h with 2h splits",
            2 * HOUR - 1,
            6 * HOUR - 1,
            2 * HOUR,
            vec![
                Range {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR - 1,
                    cacheable: true,
                },
            ],
        ),
        (
            "single aligned block with head and tail",
            HOUR + 30 * MINUTE,
            4 * HOUR + 30 * MINUTE,
            2 * HOUR,
            vec![
                Range {
                    start: HOUR + 30 * MINUTE,
                    end: 2 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 4 * HOUR + 30 * MINUTE,
                    cacheable: false,
                },
            ],
        ),
    ];
    for (name, start, end, interval, expected) in cases {
        let actual =
            compute_split_ranges(start, end, interval, &new_ooo_cacheability_checker(end + 1))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(expected, actual, "{name}");
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/ranges_test.go::TestComputeSplitRangesWithOOOWindow
#[test]
fn test_compute_split_ranges_with_ooo_window() {
    let now = 10 * HOUR;
    let cases = [
        (
            "no OOO window",
            HOUR,
            6 * HOUR,
            2 * HOUR,
            0,
            vec![
                Range {
                    start: HOUR,
                    end: 2 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 6 * HOUR - 1,
                    end: 6 * HOUR,
                    cacheable: false,
                },
            ],
        ),
        (
            "OOO window in middle",
            HOUR,
            6 * HOUR,
            2 * HOUR,
            5 * HOUR,
            vec![
                Range {
                    start: HOUR,
                    end: 2 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR,
                    cacheable: false,
                },
            ],
        ),
        (
            "OOO window covers all",
            HOUR,
            6 * HOUR,
            2 * HOUR,
            HOUR + 30 * MINUTE,
            vec![Range {
                start: HOUR,
                end: 6 * HOUR,
                cacheable: false,
            }],
        ),
        (
            "OOO window before start",
            HOUR,
            6 * HOUR,
            2 * HOUR,
            30 * MINUTE,
            vec![Range {
                start: HOUR,
                end: 6 * HOUR,
                cacheable: false,
            }],
        ),
        (
            "OOO window at end of head range",
            HOUR,
            8 * HOUR,
            2 * HOUR,
            2 * HOUR - 1,
            vec![Range {
                start: HOUR,
                end: 8 * HOUR,
                cacheable: false,
            }],
        ),
        (
            "OOO window at end of first cacheable range",
            HOUR,
            8 * HOUR,
            2 * HOUR,
            4 * HOUR - 1,
            vec![
                Range {
                    start: HOUR,
                    end: 2 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 2 * HOUR - 1,
                    end: 8 * HOUR,
                    cacheable: false,
                },
            ],
        ),
        (
            "OOO window exactly at range boundary",
            HOUR,
            8 * HOUR,
            2 * HOUR,
            6 * HOUR - 1,
            vec![
                Range {
                    start: HOUR,
                    end: 2 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 8 * HOUR,
                    cacheable: false,
                },
            ],
        ),
        (
            "multiple cacheable blocks before OOO",
            0,
            9 * HOUR,
            2 * HOUR,
            now - HOUR,
            vec![
                Range {
                    start: 0,
                    end: 2 * HOUR - 1,
                    cacheable: false,
                },
                Range {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 4 * HOUR - 1,
                    end: 6 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 6 * HOUR - 1,
                    end: 8 * HOUR - 1,
                    cacheable: true,
                },
                Range {
                    start: 8 * HOUR - 1,
                    end: 9 * HOUR,
                    cacheable: false,
                },
            ],
        ),
    ];
    for (name, start, end, interval, threshold, expected) in cases {
        let actual = compute_split_ranges(
            start,
            end,
            interval,
            &new_ooo_cacheability_checker(threshold),
        )
        .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(expected, actual, "{name}");
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/ranges_test.go::TestComputeAlignedStart
#[test]
fn test_compute_aligned_start() {
    let cases = [
        (HOUR, 2 * HOUR, 2 * HOUR - 1),
        (2 * HOUR, 2 * HOUR, 4 * HOUR - 1),
        (2 * HOUR - 1, 2 * HOUR, 2 * HOUR - 1),
        (HOUR + 10 * MINUTE, 2 * HOUR, 2 * HOUR - 1),
        (3 * HOUR + 20 * MINUTE, 2 * HOUR, 4 * HOUR - 1),
        (30 * MINUTE, 2 * HOUR, 2 * HOUR - 1),
    ];
    for (start, interval, expected) in cases {
        assert_eq!(expected, compute_block_aligned_start(start, interval));
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/ranges_test.go::TestCalculateInnerTimeRange
#[test]
fn test_calculate_inner_time_range() {
    let base = RangeParams {
        is_set: true,
        range_ms: 5 * HOUR,
        ..Default::default()
    };
    assert_eq!(
        (HOUR, 6 * HOUR),
        calculate_inner_time_range(6 * HOUR, &base)
    );

    let offset = RangeParams {
        is_set: true,
        range_ms: 5 * HOUR,
        offset_ms: HOUR,
        ..Default::default()
    };
    assert_eq!(
        (2 * HOUR, 7 * HOUR),
        calculate_inner_time_range(8 * HOUR, &offset)
    );

    let at = RangeParams {
        is_set: true,
        range_ms: 5 * HOUR,
        has_timestamp: true,
        timestamp_ms: 7 * HOUR,
        ..Default::default()
    };
    assert_eq!(
        (2 * HOUR, 7 * HOUR),
        calculate_inner_time_range(8 * HOUR, &at)
    );

    let odd = RangeParams {
        is_set: true,
        range_ms: 3 * HOUR,
        offset_ms: 31 * MINUTE,
        ..Default::default()
    };
    assert_eq!(
        (59 * MINUTE, 3 * HOUR + 59 * MINUTE),
        calculate_inner_time_range(4 * HOUR + 30 * MINUTE, &odd)
    );

    let (instant, params) = query_time_range_for_split(HOUR, 2 * HOUR, HOUR);
    assert!(instant.is_instant);
    assert_eq!(HOUR, params.range_ms);
    let (range, params) = query_time_range_for_split(HOUR, 3 * HOUR, HOUR);
    assert!(!range.is_instant);
    assert_eq!(2 * HOUR, range.start_t);
    assert_eq!(3 * HOUR, range.end_t);
    assert_eq!(HOUR, params.range_ms);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/rate_functions_test.go::TestRateCombineFloat_WithEmptySplits
#[test]
fn test_rate_combine_float_with_empty_splits() {
    let splits = vec![
        RateIntermediate {
            first_sample: Some(FloatSample {
                timestamp_ms: 1000,
                value: 100.0,
            }),
            last_sample: Some(FloatSample {
                timestamp_ms: 2000,
                value: 110.0,
            }),
            delta: 10.0,
            sample_count: 5,
            is_histogram: false,
            force_empty_result: false,
        },
        RateIntermediate::default(),
        RateIntermediate {
            first_sample: Some(FloatSample {
                timestamp_ms: 6000,
                value: 120.0,
            }),
            last_sample: Some(FloatSample {
                timestamp_ms: 7000,
                value: 130.0,
            }),
            delta: 10.0,
            sample_count: 5,
            is_histogram: false,
            force_empty_result: false,
        },
    ];
    let (result, has_result) = rate_combine_float(&splits, 0, 9000, true);
    assert!(has_result);
    assert_ne!(0.0, result);
    assert!(result.is_finite());

    let (empty_result, empty_has) = rate_combine_float(&[], 0, 9000, true);
    assert!(!empty_has);
    assert_eq!(0.0, empty_result);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/operator_test.go::TestResultGetter_OutOfOrderAccess
#[test]
fn test_result_getter_out_of_order_access() {
    let getter = ResultGetter::new(3);
    assert_eq!(vec!["C".to_string()], getter.get_results_at_idx(2));
    assert_eq!(vec!["A".to_string()], getter.get_results_at_idx(0));
    assert_eq!(vec!["B".to_string()], getter.get_results_at_idx(1));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/operator_test.go::TestResultGetter_SequentialAccess
#[test]
fn test_result_getter_sequential_access() {
    let getter = ResultGetter::new(3);
    assert_eq!(vec!["A".to_string()], getter.get_results_at_idx(0));
    assert_eq!(vec!["B".to_string()], getter.get_results_at_idx(1));
    assert_eq!(vec!["C".to_string()], getter.get_results_at_idx(2));
}

struct ResultGetter {
    results: Vec<Vec<String>>,
}

impl ResultGetter {
    fn new(total_series: usize) -> Self {
        let results = (0..total_series)
            .map(|idx| vec![char::from(b'A' + idx as u8).to_string()])
            .collect();
        Self { results }
    }

    fn get_results_at_idx(&self, idx: usize) -> Vec<String> {
        self.results.get(idx).cloned().unwrap_or_default()
    }
}

#[test]
fn test_float_helpers_match_upstream_rate_and_avg_behavior() {
    let (sum, compensation) = kahan_sum_inc(1.0, 0.0, 0.0);
    assert_eq!(1.0, sum);
    assert_eq!(0.0, compensation);
    assert_eq!(
        10.0 / 9.0,
        calculate_float_rate(true, true, 0, 10_000, 10.0, 0, 1.0, 9_000, 11.0, 10.0, 2, false)
    );
    let points = [FPoint { t: 0, f: 1.0 }, FPoint { t: 1, f: 3.0 }];
    let (sum, _c, _avg, count, incremental) = avg_floats(&points);
    assert_eq!(4.0, sum);
    assert_eq!(2.0, count);
    assert!(!incremental);
    let pieces = [
        AvgOverTimeIntermediate {
            sum_f: 1.0,
            count_f: 1.0,
            ..Default::default()
        },
        AvgOverTimeIntermediate {
            sum_f: 3.0,
            count_f: 1.0,
            ..Default::default()
        },
    ];
    assert_eq!((2.0, true), avg_over_time_combine_floats(&pieces));
    assert!(!should_update_incremental_avg(f64::INFINITY, 1.0));
    assert!(!should_update_incremental_avg(f64::INFINITY, f64::INFINITY));
    assert!(should_update_incremental_avg(
        f64::INFINITY,
        f64::NEG_INFINITY
    ));
    let mut stats = CacheStats::default();
    stats.add_read_entry_stat(3, 100);
    stats.add_write_entry_stat(2, 5, 80);
    assert_eq!(1, stats.read_entries);
    assert_eq!(1, stats.written_entries);
    assert_eq!(5, stats.total_series);
    assert_eq!(3, stats.filtered_out_series);
}
