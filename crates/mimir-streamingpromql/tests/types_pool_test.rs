#![allow(clippy::unwrap_used)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_streamingpromql::types::{
    ensure_fpoint_capacity_power_of_two, ensure_hpoint_capacity_power_of_two, is_power_of_two,
    FPoint, HPoint, LimitingBucketedPool, F_POINT_SIZE, H_POINT_SIZE,
    MAX_EXPECTED_POINTS_PER_SERIES, MAX_EXPECTED_SERIES_PER_RESULT,
};
use mimir_tsdb::chunkenc::FloatHistogram;

fn tracker(limit: u64) -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::new(limit, None))
}

#[test]
// Upstream: pkg/streamingpromql/types/pool_test.go::TestMaxExpectedSeriesPerResultConstantIsPowerOfTwo
fn test_max_expected_series_per_result_constant_is_power_of_two() {
    assert!(is_power_of_two(MAX_EXPECTED_SERIES_PER_RESULT));
}

#[test]
// Upstream: pkg/streamingpromql/types/pool_test.go::TestEnsureFPointSliceCapacityIsPowerOfTwo
fn test_ensure_fpoint_slice_capacity_is_power_of_two() {
    let cases = [
        (0, 0, 0),
        (0, 1, 1),
        (1, 1, 1),
        (0, 2, 2),
        (1, 2, 2),
        (2, 2, 2),
        (2, 3, 4),
        (3, 3, 4),
        (4, 4, 4),
        (5, 5, 8),
        (6, 6, 8),
        (7, 7, 8),
    ];

    for (len, cap, expected_cap) in cases {
        let tracker = tracker(0);
        let mut input = Vec::with_capacity(cap);
        for idx in 0..len {
            input.push(FPoint::new(idx as i64, idx as f64 * 10.0));
        }
        tracker
            .increase_memory_consumption_by_source(
                cap as u64 * F_POINT_SIZE,
                MemoryConsumptionSource::FPointSlices,
            )
            .unwrap();
        let mut input_for_pool = Vec::with_capacity(cap);
        input_for_pool.extend_from_slice(&input);
        let output = ensure_fpoint_capacity_power_of_two(input_for_pool, &tracker).unwrap();
        assert_eq!(len, output.len());
        assert_eq!(expected_cap, output.capacity());
        assert_eq!(input, output);
        assert_eq!(
            expected_cap as u64 * F_POINT_SIZE,
            tracker.current_estimated_memory_consumption_bytes()
        );
        assert_eq!(
            if cap == expected_cap {
                expected_cap as u64 * F_POINT_SIZE
            } else {
                (expected_cap + cap) as u64 * F_POINT_SIZE
            },
            tracker.peak_estimated_memory_consumption_bytes()
        );
    }
}

#[test]
// Upstream: pkg/streamingpromql/types/pool_test.go::TestEnsureHPointSliceCapacityIsPowerOfTwo
fn test_ensure_hpoint_slice_capacity_is_power_of_two() {
    let cases = [
        (0, 0, 0),
        (0, 1, 1),
        (1, 1, 1),
        (0, 2, 2),
        (1, 2, 2),
        (2, 2, 2),
        (2, 3, 4),
        (3, 3, 4),
        (4, 4, 4),
        (5, 5, 8),
        (6, 6, 8),
        (7, 7, 8),
    ];

    for (len, cap, expected_cap) in cases {
        let tracker = tracker(0);
        let mut input = Vec::with_capacity(cap);
        for idx in 0..len {
            input.push(HPoint::new(
                idx as i64,
                Some(Arc::new(FloatHistogram {
                    count: idx as f64 * 10.0,
                    ..FloatHistogram::default()
                })),
            ));
        }
        tracker
            .increase_memory_consumption_by_source(
                cap as u64 * H_POINT_SIZE,
                MemoryConsumptionSource::HPointSlices,
            )
            .unwrap();
        let mut input_for_pool = Vec::with_capacity(cap);
        input_for_pool.extend_from_slice(&input);
        let output = ensure_hpoint_capacity_power_of_two(input_for_pool, &tracker).unwrap();
        assert_eq!(len, output.len());
        assert_eq!(expected_cap, output.capacity());
        assert_eq!(input, output);
        assert_eq!(
            expected_cap as u64 * H_POINT_SIZE,
            tracker.current_estimated_memory_consumption_bytes()
        );
        assert_eq!(
            if cap == expected_cap {
                expected_cap as u64 * H_POINT_SIZE
            } else {
                (expected_cap + cap) as u64 * H_POINT_SIZE
            },
            tracker.peak_estimated_memory_consumption_bytes()
        );
    }
}

#[test]
// Upstream: pkg/streamingpromql/types/limiting_pool_test.go::TestLimitingBucketedPool_Unlimited
fn test_limiting_bucketed_pool_unlimited() {
    let tracker = tracker(0);
    let pool = LimitingBucketedPool::new(
        MemoryConsumptionSource::FPointSlices,
        F_POINT_SIZE,
        false,
        Arc::new(AtomicBool::new(true)),
        Some(|point: FPoint| point),
        None,
    );
    let s100 = pool.get(100, &tracker).unwrap();
    assert_eq!(128, s100.capacity());
    assert_eq!(
        128 * F_POINT_SIZE,
        tracker.current_estimated_memory_consumption_bytes()
    );
    let s2 = pool.get(2, &tracker).unwrap();
    assert_eq!(2, s2.capacity());
    assert_eq!(
        130 * F_POINT_SIZE,
        tracker.current_estimated_memory_consumption_bytes()
    );
    let mut s100 = s100;
    pool.put(&mut s100, &tracker);
    assert_eq!(
        2 * F_POINT_SIZE,
        tracker.current_estimated_memory_consumption_bytes()
    );
    let s5 = pool.get(5, &tracker).unwrap();
    assert_eq!(8, s5.capacity());
    assert_eq!(
        10 * F_POINT_SIZE,
        tracker.current_estimated_memory_consumption_bytes()
    );
    let s200 = pool.get(200, &tracker).unwrap();
    assert_eq!(256, s200.capacity());
    assert_eq!(
        266 * F_POINT_SIZE,
        tracker.current_estimated_memory_consumption_bytes()
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/limiting_pool_test.go::TestLimitingPool_Limited
fn test_limiting_pool_limited() {
    let limit = 11 * F_POINT_SIZE;
    let tracker = tracker(limit);
    let pool = LimitingBucketedPool::new(
        MemoryConsumptionSource::FPointSlices,
        F_POINT_SIZE,
        false,
        Arc::new(AtomicBool::new(true)),
        Some(|point: FPoint| point),
        None,
    );
    let s7 = pool.get(7, &tracker).unwrap();
    assert_eq!(8, s7.capacity());
    let mut s1 = pool.get(1, &tracker).unwrap();
    assert_eq!(1, s1.capacity());
    pool.put(&mut s1, &tracker);
    assert!(pool.get(4, &tracker).is_err());
    assert_eq!(
        8 * F_POINT_SIZE,
        tracker.current_estimated_memory_consumption_bytes()
    );
    assert!(pool.get(3, &tracker).is_err());
    for idx in 0..3 {
        let s = pool.get(1, &tracker).unwrap();
        assert_eq!(1, s.capacity());
        assert_eq!(
            (9 + idx) * F_POINT_SIZE,
            tracker.current_estimated_memory_consumption_bytes()
        );
        std::mem::forget(s);
    }
    assert!(pool.get(1, &tracker).is_err());
}

#[test]
// Upstream: pkg/streamingpromql/types/limiting_pool_test.go::TestLimitingPool_ClearsReturnedSlices
fn test_limiting_pool_clears_returned_slices() {
    let tracker = tracker(0);
    let pool = LimitingBucketedPool::new(
        MemoryConsumptionSource::Float64Slices,
        8,
        true,
        Arc::new(AtomicBool::new(true)),
        None,
        None,
    );
    let mut s = pool.get(2, &tracker).unwrap();
    s.extend_from_slice(&[123.0, 456.0]);
    pool.put(&mut s, &tracker);
    let mut s = pool.get(2, &tracker).unwrap();
    s.resize(2, 0.0);
    assert_eq!(vec![0.0, 0.0], s);

    let pool = LimitingBucketedPool::new(
        MemoryConsumptionSource::BoolSlices,
        1,
        true,
        Arc::new(AtomicBool::new(true)),
        None,
        None,
    );
    let mut s = pool.get(2, &tracker).unwrap();
    s.extend_from_slice(&[false, true]);
    pool.put(&mut s, &tracker);
    let mut s = pool.get(2, &tracker).unwrap();
    s.resize(2, false);
    assert_eq!(vec![false, false], s);

    let pool = LimitingBucketedPool::new(
        MemoryConsumptionSource::HistogramPointerSlices,
        8,
        true,
        Arc::new(AtomicBool::new(true)),
        None,
        None,
    );
    let mut s = pool.get(2, &tracker).unwrap();
    s.push(Some(Arc::new(FloatHistogram {
        count: 1.0,
        ..FloatHistogram::default()
    })));
    pool.put(&mut s, &tracker);
    let mut s = pool.get(2, &tracker).unwrap();
    s.resize_with(2, || None);
    assert_eq!(2, s.len());
    assert!(s.iter().all(Option::is_none));
}

#[test]
// Upstream: pkg/streamingpromql/types/limiting_pool_test.go::TestLimitingPool_Mangling
fn test_limiting_pool_mangling() {
    let tracker = tracker(0);
    let enabled = Arc::new(AtomicBool::new(false));
    let pool = LimitingBucketedPool::new(
        MemoryConsumptionSource::IntSlices,
        1,
        false,
        enabled.clone(),
        Some(|_| 123),
        None,
    );
    let mut s = pool.get(4, &tracker).unwrap();
    s.extend_from_slice(&[1000, 2000, 3000, 4000]);
    pool.put(&mut s, &tracker);
    assert_eq!(4, s.capacity());

    enabled.store(true, Ordering::Relaxed);
    let mut s = pool.get(4, &tracker).unwrap();
    s.extend_from_slice(&[1000, 2000, 3000, 4000]);
    let ptr = s.as_ptr();
    pool.put(&mut s, &tracker);
    assert_eq!(4, s.capacity());
    assert_eq!(ptr, s.as_ptr());
}

#[test]
// Upstream: pkg/streamingpromql/types/limiting_pool_test.go::TestLimitingBucketedPool_AppendToSlice
fn test_limiting_bucketed_pool_append_to_slice() {
    let tracker = tracker(0);
    let hook_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hook_calls_clone = hook_calls.clone();
    let pool = LimitingBucketedPool::new(
        MemoryConsumptionSource::FPointSlices,
        F_POINT_SIZE,
        false,
        Arc::new(AtomicBool::new(true)),
        Some(|point: FPoint| point),
        Some(Arc::new(move |_, _| {
            hook_calls_clone.fetch_add(1, Ordering::Relaxed);
        })),
    );
    let mut s1 = pool.get(2, &tracker).unwrap();
    pool.append_to_slice(
        &mut s1,
        &[FPoint::new(1, 1.0), FPoint::new(2, 2.0)],
        &tracker,
    )
    .unwrap();
    assert_eq!(2, s1.capacity());
    assert_eq!(2, s1.len());
    pool.append_to_slice(
        &mut s1,
        &[
            FPoint::new(3, 3.0),
            FPoint::new(4, 4.0),
            FPoint::new(5, 5.0),
        ],
        &tracker,
    )
    .unwrap();
    assert_eq!(8, s1.capacity());
    assert_eq!(
        vec![
            FPoint::new(1, 1.0),
            FPoint::new(2, 2.0),
            FPoint::new(3, 3.0),
            FPoint::new(4, 4.0),
            FPoint::new(5, 5.0)
        ],
        s1
    );
    assert_eq!(1, hook_calls.load(Ordering::Relaxed));
}

#[test]
// Upstream: pkg/streamingpromql/types/limiting_pool_test.go::TestLimitingBucketedPool_AppendToSlice_Error
fn test_limiting_bucketed_pool_append_to_slice_error() {
    let tracker = tracker(2 * F_POINT_SIZE);
    let pool = LimitingBucketedPool::new(
        MemoryConsumptionSource::FPointSlices,
        F_POINT_SIZE,
        false,
        Arc::new(AtomicBool::new(true)),
        Some(|point: FPoint| point),
        None,
    );
    let mut s = pool.get(2, &tracker).unwrap();
    pool.append_to_slice(
        &mut s,
        &[FPoint::new(1, 1.0), FPoint::new(2, 2.0)],
        &tracker,
    )
    .unwrap();
    assert!(pool
        .append_to_slice(
            &mut s,
            &[FPoint::new(3, 3.0), FPoint::new(4, 4.0)],
            &tracker
        )
        .is_err());
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}

#[test]
// Upstream: pkg/streamingpromql/types/limiting_pool_test.go::TestLimitingBucketedPool_MaxExpectedPointsPerSeriesConstantIsPowerOfTwo
fn test_limiting_bucketed_pool_max_expected_points_per_series_constant_is_power_of_two() {
    assert!(is_power_of_two(MAX_EXPECTED_POINTS_PER_SERIES));
}
