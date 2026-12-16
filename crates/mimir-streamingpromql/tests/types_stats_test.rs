#![allow(clippy::unwrap_used)]
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;
use mimir_proto::streamingpromqlpb;
use mimir_streamingpromql::types::{
    FPoint, FPointRingBuffer, HPoint, HPointRingBuffer, OperatorEvaluationStats, QueryTimeRange,
};
use mimir_tsdb::chunkenc::FloatHistogram;

fn range(start: i64, end: i64, step: i64) -> QueryTimeRange {
    QueryTimeRange::new_range(start, end, step)
}

fn instant(t: i64) -> QueryTimeRange {
    QueryTimeRange::new_instant(t)
}

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn stats(tr: QueryTimeRange, subsets: usize) -> OperatorEvaluationStats {
    OperatorEvaluationStats::new(tr, subsets, SafeStats::new())
}

fn encoded(
    s: &OperatorEvaluationStats,
) -> streamingpromqlpb::types::EncodedOperatorEvaluationStats {
    s.encode()
}

fn subset_values(s: &OperatorEvaluationStats) -> [Vec<i64>; 3] {
    let encoded = encoded(s);
    [
        encoded.all_series.samples_processed_per_step,
        encoded.all_series.samples_read_if_subsequent_step,
        encoded.all_series.samples_read_if_first_step,
    ]
}

fn subset_at(s: &OperatorEvaluationStats, idx: usize) -> [Vec<i64>; 3] {
    let encoded = encoded(s);
    let subset = &encoded.subsets[idx];
    [
        subset.samples_processed_per_step.clone(),
        subset.samples_read_if_subsequent_step.clone(),
        subset.samples_read_if_first_step.clone(),
    ]
}

fn node_at(s: &OperatorEvaluationStats, node: i64) -> [Vec<i64>; 3] {
    let encoded = encoded(s);
    let node = encoded
        .all_series
        .samples_per_node
        .into_iter()
        .find(|n| n.node_id == node)
        .unwrap();
    [
        node.samples_processed_per_step,
        node.samples_read_if_subsequent_step,
        node.samples_read_if_first_step,
    ]
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_TrackSampleForInstantVectorSelector
fn test_operator_evaluation_stats_track_sample_for_instant_vector_selector() {
    let tr = range(0, 120_000, 60_000);
    let mut s = stats(tr, 0);
    s.track_sample_for_instant_vector_selector(0, 1, &[], 0)
        .unwrap();
    s.track_sample_for_instant_vector_selector(0, 2, &[], 0)
        .unwrap();
    s.track_sample_for_instant_vector_selector(60_000, 1, &[], 0)
        .unwrap();
    s.track_sample_for_instant_vector_selector(120_000, 4, &[], 0)
        .unwrap();
    assert_eq!(
        [vec![3, 1, 4], vec![3, 1, 4], vec![3, 1, 4]],
        subset_values(&s)
    );
    assert_eq!(8, s.get_total_samples_processed());
    s.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_TrackSamplesForRangeVectorSelector
fn test_operator_evaluation_stats_track_samples_for_range_vector_selector() {
    let tr = range(0, 120_000, 60_000);
    let mut s = stats(tr, 0);
    let trk = tracker();
    let mut floats = FPointRingBuffer::new(trk.clone());
    let mut histograms = HPointRingBuffer::new(trk.clone());
    for t in [-3_000, -2_000, -1_000, 0] {
        floats.append(FPoint::new(t, 0.0), &trk).unwrap();
    }
    s.track_samples_for_range_vector_selector(0, &floats, &histograms, -4_000, 0, false, &[], 0)
        .unwrap();
    assert_eq!(
        [vec![4, 0, 0], vec![4, 0, 0], vec![4, 0, 0]],
        subset_values(&s)
    );
    s.track_samples_for_range_vector_selector(
        0,
        &floats,
        &histograms,
        -4_000,
        -1_000,
        false,
        &[],
        0,
    )
    .unwrap();
    assert_eq!(
        [vec![7, 0, 0], vec![7, 0, 0], vec![7, 0, 0]],
        subset_values(&s)
    );
    s.track_samples_for_range_vector_selector(
        60_000,
        &floats,
        &histograms,
        -4_000,
        0,
        false,
        &[],
        0,
    )
    .unwrap();
    assert_eq!(
        [vec![7, 4, 0], vec![7, 4, 0], vec![7, 4, 0]],
        subset_values(&s)
    );

    floats.release(&trk);
    histograms.release(&trk);
    for t in [-120_001, -120_000, -3_000, -2_000, -1_000, 0] {
        floats.append(FPoint::new(t, 0.0), &trk).unwrap();
    }
    s.track_samples_for_range_vector_selector(0, &floats, &histograms, -180_000, 0, false, &[], 0)
        .unwrap();
    assert_eq!(
        [vec![13, 4, 0], vec![11, 4, 0], vec![13, 4, 0]],
        subset_values(&s)
    );
    s.track_samples_for_range_vector_selector(
        60_000,
        &floats,
        &histograms,
        -180_000,
        0,
        false,
        &[],
        0,
    )
    .unwrap();
    assert_eq!(
        [vec![13, 10, 0], vec![11, 8, 0], vec![13, 10, 0]],
        subset_values(&s)
    );
    floats.release(&trk);
    histograms.release(&trk);
    s.track_samples_for_range_vector_selector(0, &floats, &histograms, -4_000, 0, false, &[], 0)
        .unwrap();
    assert_eq!(
        [vec![13, 10, 0], vec![11, 8, 0], vec![13, 10, 0]],
        subset_values(&s)
    );
    s.close();
    floats.close(&trk);
    histograms.close(&trk);
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_TrackSamplesForRangeVectorSelector_FloatsAndHistograms
fn test_operator_evaluation_stats_track_samples_for_range_vector_selector_floats_and_histograms() {
    let tr = range(0, 120_000, 60_000);
    let mut s = stats(tr, 0);
    let trk = tracker();
    let mut floats = FPointRingBuffer::new(trk.clone());
    let mut histograms = HPointRingBuffer::new(trk.clone());
    let h = FloatHistogram::default();
    floats.append(FPoint::new(-3_000, 0.0), &trk).unwrap();
    histograms
        .append(HPoint::new(-2_000, Some(Arc::new(h.clone()))), &trk)
        .unwrap();
    floats.append(FPoint::new(-1_000, 0.0), &trk).unwrap();
    s.track_samples_for_range_vector_selector(0, &floats, &histograms, -4_000, 0, false, &[], 0)
        .unwrap();
    let equivalent = mimir_streamingpromql::types::ring::equivalent_float_sample_count(Some(&h));
    assert_eq!(
        [
            vec![2 + equivalent, 0, 0],
            vec![2 + equivalent, 0, 0],
            vec![2 + equivalent, 0, 0]
        ],
        subset_values(&s)
    );
    s.close();
    floats.close(&trk);
    histograms.close(&trk);
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_TrackSamplesForRangeVectorSelector_FixedTimestamp
fn test_operator_evaluation_stats_track_samples_for_range_vector_selector_fixed_timestamp() {
    let tr = range(0, 120_000, 60_000);
    let mut s = stats(tr, 0);
    let trk = tracker();
    let mut floats = FPointRingBuffer::new(trk.clone());
    let mut histograms = HPointRingBuffer::new(trk.clone());
    for t in [-2_000, -1_000, 0] {
        floats.append(FPoint::new(t, 0.0), &trk).unwrap();
    }
    s.track_samples_for_range_vector_selector(0, &floats, &histograms, -4_000, 0, true, &[], 0)
        .unwrap();
    assert_eq!(
        [vec![3, 0, 0], vec![0, 0, 0], vec![3, 0, 0]],
        subset_values(&s)
    );
    s.track_samples_for_range_vector_selector(
        60_000,
        &floats,
        &histograms,
        -4_000,
        0,
        true,
        &[],
        0,
    )
    .unwrap();
    assert_eq!(
        [vec![3, 3, 0], vec![0, 0, 0], vec![3, 3, 0]],
        subset_values(&s)
    );
    s.close();
    floats.close(&trk);
    histograms.close(&trk);
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Subsets_TrackSampleForInstantVectorSelector
fn test_operator_evaluation_stats_subsets_track_sample_for_instant_vector_selector() {
    let mut s = stats(range(0, 120_000, 60_000), 2);
    s.track_sample_for_instant_vector_selector(0, 3, &[true, false], 0)
        .unwrap();
    s.track_sample_for_instant_vector_selector(60_000, 2, &[false, true], 0)
        .unwrap();
    s.track_sample_for_instant_vector_selector(120_000, 1, &[false, false], 0)
        .unwrap();
    assert_eq!(
        [vec![3, 2, 1], vec![3, 2, 1], vec![3, 2, 1]],
        subset_values(&s)
    );
    assert_eq!(
        [vec![3, 0, 0], vec![3, 0, 0], vec![3, 0, 0]],
        subset_at(&s, 0)
    );
    assert_eq!(
        [vec![0, 2, 0], vec![0, 2, 0], vec![0, 2, 0]],
        subset_at(&s, 1)
    );
    s.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Subsets_TrackSamplesForRangeVectorSelector
fn test_operator_evaluation_stats_subsets_track_samples_for_range_vector_selector() {
    let mut s = stats(range(0, 120_000, 60_000), 1);
    let trk = tracker();
    let mut floats = FPointRingBuffer::new(trk.clone());
    let mut histograms = HPointRingBuffer::new(trk.clone());
    for t in [-3_000, -2_000, -1_000, 0] {
        floats.append(FPoint::new(t, 0.0), &trk).unwrap();
    }
    s.track_samples_for_range_vector_selector(
        0,
        &floats,
        &histograms,
        -4_000,
        0,
        false,
        &[true],
        0,
    )
    .unwrap();
    s.track_samples_for_range_vector_selector(
        60_000,
        &floats,
        &histograms,
        -4_000,
        0,
        false,
        &[false],
        0,
    )
    .unwrap();
    assert_eq!(
        [vec![4, 4, 0], vec![4, 4, 0], vec![4, 4, 0]],
        subset_values(&s)
    );
    assert_eq!(
        [vec![4, 0, 0], vec![4, 0, 0], vec![4, 0, 0]],
        subset_at(&s, 0)
    );
    s.close();
    floats.close(&trk);
    histograms.close(&trk);
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_MultiNode_TrackSampleForInstantVectorSelector
fn test_operator_evaluation_stats_multi_node_track_sample_for_instant_vector_selector() {
    let mut s = stats(range(0, 120_000, 60_000), 0);
    s.track_sample_for_instant_vector_selector(0, 3, &[], 1)
        .unwrap();
    s.track_sample_for_instant_vector_selector(60_000, 2, &[], 2)
        .unwrap();
    assert_eq!(
        [vec![3, 0, 0], vec![3, 0, 0], vec![3, 0, 0]],
        node_at(&s, 1)
    );
    assert_eq!(
        [vec![0, 2, 0], vec![0, 2, 0], vec![0, 2, 0]],
        node_at(&s, 2)
    );
    s.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_MultiNode_TrackSamplesForRangeVectorSelector
fn test_operator_evaluation_stats_multi_node_track_samples_for_range_vector_selector() {
    let mut s = stats(range(0, 120_000, 60_000), 0);
    let trk = tracker();
    let mut floats = FPointRingBuffer::new(trk.clone());
    let mut histograms = HPointRingBuffer::new(trk.clone());
    for t in [-3_000, -2_000, -1_000, 0] {
        floats.append(FPoint::new(t, 0.0), &trk).unwrap();
    }
    s.track_samples_for_range_vector_selector(0, &floats, &histograms, -4_000, 0, false, &[], 1)
        .unwrap();
    s.track_samples_for_range_vector_selector(
        60_000,
        &floats,
        &histograms,
        -4_000,
        0,
        false,
        &[],
        2,
    )
    .unwrap();
    assert_eq!(
        [vec![4, 0, 0], vec![4, 0, 0], vec![4, 0, 0]],
        node_at(&s, 1)
    );
    assert_eq!(
        [vec![0, 4, 0], vec![0, 4, 0], vec![0, 4, 0]],
        node_at(&s, 2)
    );
    s.close();
    floats.close(&trk);
    histograms.close(&trk);
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Add
fn test_operator_evaluation_stats_add() {
    let mut s1 = stats(range(0, 120_000, 60_000), 0);
    let mut s2 = stats(range(0, 120_000, 60_000), 0);
    for (step, count) in [(0, 10), (60_000, 20), (120_000, 30)] {
        s1.track_sample_for_instant_vector_selector(step, count, &[], 0)
            .unwrap();
    }
    for (step, count) in [(0, 40), (60_000, 50), (120_000, 60)] {
        s2.track_sample_for_instant_vector_selector(step, count, &[], 0)
            .unwrap();
    }
    s1.add(&s2).unwrap();
    assert_eq!(
        [vec![50, 70, 90], vec![50, 70, 90], vec![50, 70, 90]],
        subset_values(&s1)
    );
    assert_eq!(
        [vec![40, 50, 60], vec![40, 50, 60], vec![40, 50, 60]],
        subset_values(&s2)
    );
    s1.close();
    s2.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Add_DifferentTimeRanges
fn test_operator_evaluation_stats_add_different_time_ranges() {
    let mut s1 = stats(range(0, 120_000, 60_000), 0);
    let mut s2 = stats(range(0, 180_000, 60_000), 0);
    assert_eq!(
        "cannot add OperatorEvaluationStats with different time ranges",
        s1.add(&s2).unwrap_err().to_string()
    );
    s1.close();
    s2.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Add_WithSubsets
fn test_operator_evaluation_stats_add_with_subsets() {
    let mut with = stats(range(0, 120_000, 60_000), 1);
    let mut without = stats(range(0, 120_000, 60_000), 0);
    with.track_sample_for_instant_vector_selector(0, 5, &[true], 0)
        .unwrap();
    with.track_sample_for_instant_vector_selector(0, 5, &[false], 0)
        .unwrap();
    with.track_sample_for_instant_vector_selector(60_000, 20, &[false], 0)
        .unwrap();
    without
        .track_sample_for_instant_vector_selector(0, 40, &[], 0)
        .unwrap();
    without
        .track_sample_for_instant_vector_selector(60_000, 50, &[], 0)
        .unwrap();
    with.add(&without).unwrap();
    assert_eq!(
        [vec![50, 70, 0], vec![50, 70, 0], vec![50, 70, 0]],
        subset_values(&with)
    );
    assert_eq!(
        [vec![45, 50, 0], vec![45, 50, 0], vec![45, 50, 0]],
        subset_at(&with, 0)
    );

    let mut without2 = stats(range(0, 120_000, 60_000), 0);
    let with2 = stats(range(0, 120_000, 60_000), 1);
    assert_eq!(
        "cannot add an OperatorEvaluationStats instance that has subsets",
        without2.add(&with2).unwrap_err().to_string()
    );
    assert!(without2.add(&with2).is_err());
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Add_WithMultiNode
fn test_operator_evaluation_stats_add_with_multi_node() {
    let mut s1 = stats(instant(0), 0);
    let mut s2 = stats(instant(0), 0);
    s1.track_sample_for_instant_vector_selector(0, 1, &[], 1)
        .unwrap();
    s1.track_sample_for_instant_vector_selector(0, 2, &[], 2)
        .unwrap();
    s2.track_sample_for_instant_vector_selector(0, 3, &[], 1)
        .unwrap();
    s2.track_sample_for_instant_vector_selector(0, 4, &[], 2)
        .unwrap();
    s1.add(&s2).unwrap();
    assert_eq!([vec![10], vec![10], vec![10]], subset_values(&s1));
    assert_eq!([vec![4], vec![4], vec![4]], node_at(&s1, 1));
    assert_eq!([vec![6], vec![6], vec![6]], node_at(&s1, 2));
    assert_eq!([vec![3], vec![3], vec![3]], node_at(&s2, 1));
    assert_eq!([vec![4], vec![4], vec![4]], node_at(&s2, 2));
    s1.close();
    s2.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_AddSingleStep
fn test_operator_evaluation_stats_add_single_step() {
    let mut source = stats(instant(1_234), 1);
    source
        .track_sample_for_instant_vector_selector(1_234, 10, &[true], 0)
        .unwrap();
    let mut dest = stats(instant(5_678), 1);
    dest.track_sample_for_instant_vector_selector(5_678, 20, &[true], 0)
        .unwrap();
    dest.add_single_step(&source).unwrap();
    assert_eq!([vec![30], vec![30], vec![30]], subset_values(&dest));
    assert_eq!([vec![30], vec![30], vec![30]], subset_at(&dest, 0));
    assert_eq!([vec![10], vec![10], vec![10]], subset_values(&source));
    source.close();
    dest.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperationEvaluationStats_AddSingleStep_WithMultiNode
fn test_operation_evaluation_stats_add_single_step_with_multi_node() {
    let mut source = stats(instant(1_234), 0);
    let mut dest = stats(instant(5_678), 0);
    source
        .track_sample_for_instant_vector_selector(1_234, 111, &[], 1)
        .unwrap();
    dest.track_sample_for_instant_vector_selector(5_678, 222, &[], 1)
        .unwrap();
    dest.add_single_step(&source).unwrap();
    assert_eq!([vec![333], vec![333], vec![333]], subset_values(&dest));
    assert_eq!([vec![333], vec![333], vec![333]], node_at(&dest, 1));
    assert_eq!([vec![111], vec![111], vec![111]], subset_values(&source));
    source.close();
    dest.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_AddSingleStep_MultipleSteps
fn test_operator_evaluation_stats_add_single_step_multiple_steps() {
    let mut one = stats(instant(0), 0);
    let mut many = stats(range(0, 300_000, 60_000), 0);
    assert_eq!(
        "cannot add a single step to a OperatorEvaluationStats instance from another instance with 6 steps",
        one.add_single_step(&many).unwrap_err().to_string()
    );
    assert_eq!(
        "cannot add a single step to a OperatorEvaluationStats instance with 6 steps",
        many.add_single_step(&one).unwrap_err().to_string()
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_AddSubRange
fn test_operator_evaluation_stats_add_sub_range() {
    let mut dest = stats(range(0, 300_000, 60_000), 0);
    let mut source = stats(range(60_000, 180_000, 60_000), 0);
    for (i, t) in [60_000, 120_000, 180_000].into_iter().enumerate() {
        source
            .track_sample_for_instant_vector_selector(t, i as i64 + 1, &[], 0)
            .unwrap();
    }
    dest.add_sub_range(&source).unwrap();
    assert_eq!(
        [
            vec![0, 1, 2, 3, 0, 0],
            vec![0, 1, 2, 3, 0, 0],
            vec![0, 1, 2, 3, 0, 0]
        ],
        subset_values(&dest)
    );

    let mut single = stats(range(240_000, 240_000, 1), 0);
    single
        .track_sample_for_instant_vector_selector(240_000, 4, &[], 0)
        .unwrap();
    dest.add_sub_range(&single).unwrap();
    assert_eq!(
        [
            vec![0, 1, 2, 3, 4, 0],
            vec![0, 1, 2, 3, 4, 0],
            vec![0, 1, 2, 3, 4, 0]
        ],
        subset_values(&dest)
    );

    let mut wide = stats(range(-120_000, 420_000, 60_000), 0);
    for (i, t) in (-120_000..=420_000).step_by(60_000).enumerate() {
        wide.track_sample_for_instant_vector_selector(t, i as i64 + 1, &[], 0)
            .unwrap();
    }
    dest.add_sub_range(&wide).unwrap();
    assert_eq!(
        [
            vec![3, 5, 7, 9, 11, 8],
            vec![3, 5, 7, 9, 11, 8],
            vec![3, 5, 7, 9, 11, 8]
        ],
        subset_values(&dest)
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_AddSubRange_Subsets
fn test_operator_evaluation_stats_add_sub_range_subsets() {
    let mut dest = stats(range(0, 180_000, 60_000), 1);
    let mut source = stats(instant(120_000), 1);
    source
        .track_sample_for_instant_vector_selector(120_000, 1, &[true], 0)
        .unwrap();
    source
        .track_sample_for_instant_vector_selector(120_000, 2, &[false], 0)
        .unwrap();
    dest.add_sub_range(&source).unwrap();
    assert_eq!(
        [vec![0, 0, 3, 0], vec![0, 0, 3, 0], vec![0, 0, 3, 0]],
        subset_values(&dest)
    );
    assert_eq!(
        [vec![0, 0, 1, 0], vec![0, 0, 1, 0], vec![0, 0, 1, 0]],
        subset_at(&dest, 0)
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_AddSubRange_MultiNode
fn test_operator_evaluation_stats_add_sub_range_multi_node() {
    let mut dest = stats(range(0, 180_000, 60_000), 0);
    let mut source = stats(instant(120_000), 0);
    source
        .track_sample_for_instant_vector_selector(120_000, 1, &[], 1)
        .unwrap();
    source
        .track_sample_for_instant_vector_selector(120_000, 2, &[], 2)
        .unwrap();
    dest.add_sub_range(&source).unwrap();
    assert_eq!(
        [vec![0, 0, 3, 0], vec![0, 0, 3, 0], vec![0, 0, 3, 0]],
        subset_values(&dest)
    );
    assert_eq!(
        [vec![0, 0, 1, 0], vec![0, 0, 1, 0], vec![0, 0, 1, 0]],
        node_at(&dest, 1)
    );
    assert_eq!(
        [vec![0, 0, 2, 0], vec![0, 0, 2, 0], vec![0, 0, 2, 0]],
        node_at(&dest, 2)
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_AddSubRange_SingleStepDestination
fn test_operator_evaluation_stats_add_sub_range_single_step_destination() {
    let mut dest = stats(instant(120_000), 0);
    let mut source = stats(range(0, 240_000, 60_000), 0);
    for (i, t) in (0..=240_000).step_by(60_000).enumerate() {
        source
            .track_sample_for_instant_vector_selector(t, i as i64 + 1, &[], 0)
            .unwrap();
    }
    dest.add_sub_range(&source).unwrap();
    assert_eq!([vec![3], vec![3], vec![3]], subset_values(&dest));
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_AddSubRange_ErrorCases
fn test_operator_evaluation_stats_add_sub_range_error_cases() {
    let mut receiver = stats(instant(100), 0);
    let mut other = stats(instant(100), 1);
    assert!(receiver.add_sub_range(&other).is_err());
    receiver = stats(range(100, 500, 10), 0);
    other = stats(range(1_000, 1_500, 10), 0);
    assert_eq!(
        "cannot add a sub-range from an OperatorEvaluationStats instance with time range [1000, 1500] and interval 10 ms to another instance with time range [100, 500] and interval 10 ms",
        receiver.add_sub_range(&other).unwrap_err().to_string()
    );
    other = stats(range(50, 80, 10), 0);
    assert!(receiver.add_sub_range(&other).is_err());
    other = stats(range(151, 351, 10), 0);
    assert!(receiver.add_sub_range(&other).is_err());
    receiver = stats(range(1, 50, 1), 0);
    other = stats(range(3, 7, 2), 0);
    assert_eq!(
        "cannot add a sub-range from an OperatorEvaluationStats instance with multiple steps and interval 2 ms to another instance with multiple steps and interval 1 ms",
        receiver.add_sub_range(&other).unwrap_err().to_string()
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Clone
fn test_operator_evaluation_stats_clone() {
    let mut original = stats(range(0, 120_000, 60_000), 0);
    for (i, t) in (0..=120_000).step_by(60_000).enumerate() {
        original
            .track_sample_for_instant_vector_selector(t, (i as i64 + 1) * 10, &[], 0)
            .unwrap();
    }
    let mut clone = original.clone_stats().unwrap();
    assert_eq!(subset_values(&original), subset_values(&clone));
    let mut encoded = clone.encode();
    encoded.all_series.samples_processed_per_step[0] = 99;
    assert_ne!(
        encoded.all_series.samples_processed_per_step,
        subset_values(&original)[0]
    );
    original.close();
    clone.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Clone_WithSubsets
fn test_operator_evaluation_stats_clone_with_subsets() {
    let mut original = stats(range(0, 120_000, 60_000), 1);
    original
        .track_sample_for_instant_vector_selector(0, 10, &[true], 0)
        .unwrap();
    original
        .track_sample_for_instant_vector_selector(0, 7, &[false], 0)
        .unwrap();
    let clone = original.clone_stats().unwrap();
    assert_eq!(subset_values(&original), subset_values(&clone));
    assert_eq!(subset_at(&original, 0), subset_at(&clone, 0));
    assert_eq!(1, clone.get_subset_count());
    original.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Clone_MultiNode
fn test_operator_evaluation_stats_clone_multi_node() {
    let mut original = stats(instant(0), 0);
    original
        .track_sample_for_instant_vector_selector(0, 1, &[], 1)
        .unwrap();
    original
        .track_sample_for_instant_vector_selector(0, 2, &[], 2)
        .unwrap();
    let clone = original.clone_stats().unwrap();
    assert_eq!(node_at(&original, 1), node_at(&clone, 1));
    assert_eq!(node_at(&original, 2), node_at(&clone, 2));
    original
        .track_sample_for_instant_vector_selector(0, 1, &[], 1)
        .unwrap();
    assert_eq!([vec![2], vec![2], vec![2]], node_at(&original, 1));
    assert_eq!([vec![1], vec![1], vec![1]], node_at(&clone, 1));
    original.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_CloneSingleStep
fn test_operator_evaluation_stats_clone_single_step() {
    let mut original = stats(range(0, 120_000, 60_000), 1);
    for (i, t) in (0..=120_000).step_by(60_000).enumerate() {
        let all_series_samples = (i as i64 + 1) * 10;
        let subset_samples = i as i64 + 7;
        original
            .track_sample_for_instant_vector_selector(
                t,
                all_series_samples - subset_samples,
                &[false],
                0,
            )
            .unwrap();
        original
            .track_sample_for_instant_vector_selector(t, subset_samples, &[true], 0)
            .unwrap();
    }
    let clone = original.clone_single_step(instant(60_000)).unwrap();
    assert_eq!([vec![20], vec![20], vec![20]], subset_values(&clone));
    assert_eq!([vec![8], vec![8], vec![8]], subset_at(&clone, 0));
    assert_eq!(
        [vec![10, 20, 30], vec![10, 20, 30], vec![10, 20, 30]],
        subset_values(&original)
    );
    assert_eq!(
        [vec![7, 8, 9], vec![7, 8, 9], vec![7, 8, 9]],
        subset_at(&original, 0)
    );
    original.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_Clone_InvalidTimeRanges
fn test_operator_evaluation_stats_clone_invalid_time_ranges() {
    let original = stats(range(0, 120_000, 60_000), 0);
    assert!(original
        .clone_single_step(range(0, 180_000, 60_000))
        .unwrap_err()
        .to_string()
        .contains("with 4 steps"));
    assert!(original
        .clone_single_step(instant(30_000))
        .unwrap_err()
        .to_string()
        .contains("not aligned"));
    assert!(original
        .clone_single_step(instant(300_000))
        .unwrap_err()
        .to_string()
        .contains("outside the source time range"));
    assert!(original
        .clone_single_step(instant(-60_000))
        .unwrap_err()
        .to_string()
        .contains("outside the source time range"));
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_CloneSingleStep_MultiNode
fn test_operator_evaluation_stats_clone_single_step_multi_node() {
    let mut original = stats(range(0, 120_000, 60_000), 1);
    original
        .track_sample_for_instant_vector_selector(0, 111, &[true], 1)
        .unwrap();
    original
        .track_sample_for_instant_vector_selector(60_000, 222, &[true], 1)
        .unwrap();
    original
        .track_sample_for_instant_vector_selector(60_000, 333, &[false], 2)
        .unwrap();
    original
        .track_sample_for_instant_vector_selector(120_000, 444, &[false], 2)
        .unwrap();
    let clone = original.clone_single_step(instant(60_000)).unwrap();
    assert_eq!([vec![555], vec![555], vec![555]], subset_values(&clone));
    assert_eq!([vec![222], vec![222], vec![222]], node_at(&clone, 1));
    assert_eq!([vec![333], vec![333], vec![333]], node_at(&clone, 2));
    assert_eq!([vec![222], vec![222], vec![222]], subset_at(&clone, 0));
    original.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_ComputeForSubquery
fn test_operator_evaluation_stats_compute_for_subquery() {
    let inner_tr = range(0, 600_000, 120_000);
    let processed = |i: i64| 10 + i * 10;
    let subsequent = |i: i64| 5 + i * 10;
    let first = |i: i64| 7 + i * 10;

    let mut encoded_inner = stats(inner_tr, 0).encode();
    encoded_inner.all_series.samples_processed_per_step = (0..6).map(processed).collect();
    encoded_inner.all_series.samples_read_if_subsequent_step = (0..6).map(subsequent).collect();
    encoded_inner.all_series.samples_read_if_first_step = (0..6).map(first).collect();
    let mut inner =
        OperatorEvaluationStats::decode(&encoded_inner, &tracker(), SafeStats::new()).unwrap();

    let parent = range(360_000, 600_000, 240_000);
    let result = inner
        .compute_for_subquery(parent, 360_000, None, 0)
        .unwrap();
    let enc = encoded(&result);
    assert_eq!(
        vec![
            processed(1) + processed(2) + processed(3),
            processed(3) + processed(4) + processed(5)
        ],
        enc.all_series.samples_processed_per_step
    );
    assert_eq!(
        vec![
            subsequent(1) + subsequent(2) + subsequent(3),
            subsequent(4) + subsequent(5)
        ],
        enc.all_series.samples_read_if_subsequent_step
    );
    assert_eq!(
        vec![
            first(1) + subsequent(2) + subsequent(3),
            first(3) + subsequent(4) + subsequent(5)
        ],
        enc.all_series.samples_read_if_first_step
    );

    let fixed = 480_000;
    let result = inner
        .compute_for_subquery(parent, 360_000, Some(fixed), 0)
        .unwrap();
    let enc = encoded(&result);
    assert_eq!(
        vec![
            processed(2) + processed(3) + processed(4),
            processed(2) + processed(3) + processed(4)
        ],
        enc.all_series.samples_processed_per_step
    );
    assert_eq!(vec![0, 0], enc.all_series.samples_read_if_subsequent_step);

    let result = inner
        .compute_for_subquery(instant(600_000), 360_000, None, 0)
        .unwrap();
    let enc = encoded(&result);
    assert_eq!(
        vec![processed(3) + processed(4) + processed(5)],
        enc.all_series.samples_processed_per_step
    );
    inner.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_ComputeForSubquery_WithSubsets
fn test_operator_evaluation_stats_compute_for_subquery_with_subsets() {
    let inner_tr = range(0, 600_000, 120_000);
    let mut inner = stats(inner_tr, 1);
    for i in 0..6 {
        inner
            .track_sample_for_instant_vector_selector(i * 120_000, 10 + i * 10, &[true], 0)
            .unwrap();
    }
    let parent = range(360_000, 600_000, 240_000);
    let result = inner
        .compute_for_subquery(parent, 360_000, None, 0)
        .unwrap();
    assert_eq!(1, result.get_subset_count());
    let enc = encoded(&result);
    assert_eq!(
        enc.all_series.samples_processed_per_step,
        enc.subsets[0].samples_processed_per_step
    );
    inner.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_ComputeForSubquery_MultiNode
fn test_operator_evaluation_stats_compute_for_subquery_multi_node() {
    let inner_tr = range(0, 600_000, 120_000);
    let mut inner = stats(inner_tr, 0);
    for i in 0..6 {
        inner
            .track_sample_for_instant_vector_selector(i * 120_000, i * 11, &[], 5)
            .unwrap();
    }
    let result = inner
        .compute_for_subquery(instant(600_000), 360_000, None, 0)
        .unwrap();
    let enc = encoded(&result);
    assert_eq!(1, enc.all_series.samples_per_node.len());
    assert_eq!(5, enc.all_series.samples_per_node[0].node_id);
    inner.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_ExtendStepInvariant
fn test_operator_evaluation_stats_extend_step_invariant() {
    let mut invariant = stats(instant(10_000), 0);
    invariant
        .track_sample_for_instant_vector_selector(10_000, 100, &[], 0)
        .unwrap();
    let extended = invariant
        .extend_step_invariant_to_full_range(range(20_000, 140_000, 60_000))
        .unwrap();
    assert_eq!(
        [
            vec![100, 100, 100],
            vec![100, 100, 100],
            vec![100, 100, 100]
        ],
        subset_values(&extended)
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_ExtendStepInvariant_WithSubsets
fn test_operator_evaluation_stats_extend_step_invariant_with_subsets() {
    let mut invariant = stats(instant(10_000), 1);
    invariant
        .track_sample_for_instant_vector_selector(10_000, 60, &[true], 0)
        .unwrap();
    invariant
        .track_sample_for_instant_vector_selector(10_000, 40, &[false], 0)
        .unwrap();
    let extended = invariant
        .extend_step_invariant_to_full_range(range(20_000, 140_000, 60_000))
        .unwrap();
    assert_eq!(
        [
            vec![100, 100, 100],
            vec![100, 100, 100],
            vec![100, 100, 100]
        ],
        subset_values(&extended)
    );
    assert_eq!(
        [vec![60, 60, 60], vec![60, 60, 60], vec![60, 60, 60]],
        subset_at(&extended, 0)
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_ExtendStepInvariant_MultiNode
fn test_operator_evaluation_stats_extend_step_invariant_multi_node() {
    let mut invariant = stats(instant(10_000), 0);
    invariant
        .track_sample_for_instant_vector_selector(10_000, 123, &[], 1)
        .unwrap();
    invariant
        .track_sample_for_instant_vector_selector(10_000, 456, &[], 2)
        .unwrap();
    let extended = invariant
        .extend_step_invariant_to_full_range(range(20_000, 140_000, 60_000))
        .unwrap();
    assert_eq!(
        [
            vec![579, 579, 579],
            vec![579, 579, 579],
            vec![579, 579, 579]
        ],
        subset_values(&extended)
    );
    assert_eq!(
        [
            vec![123, 123, 123],
            vec![123, 123, 123],
            vec![123, 123, 123]
        ],
        node_at(&extended, 1)
    );
    assert_eq!(
        [
            vec![456, 456, 456],
            vec![456, 456, 456],
            vec![456, 456, 456]
        ],
        node_at(&extended, 2)
    );
}
