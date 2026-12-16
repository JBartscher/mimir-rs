#![allow(clippy::unwrap_used)]
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;
use mimir_proto::streamingpromqlpb;
use mimir_streamingpromql::types::{
    annotations::Annotation, finalize_and_combine, FPoint, FPointRingBuffer, HPointRingBuffer,
    OperatorEvaluationStats, QueryTimeRange,
};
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
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_EncodingAndDecoding
fn test_operator_evaluation_stats_encoding_and_decoding() {
    for (name, mut original) in [
        ("instant no subsets", stats(instant(1_000), 0)),
        ("instant subsets", stats(instant(1_000), 2)),
        ("range no subsets", stats(range(1_000, 3_000, 1_000), 0)),
        ("range subsets", stats(range(1_000, 3_000, 1_000), 2)),
    ] {
        for (idx, _t) in (0..original.time_range().step_count).enumerate() {
            let time = original.time_range().index_time(idx as i64);
            original
                .track_sample_for_instant_vector_selector(
                    time,
                    100 + idx as i64,
                    &vec![true; original.get_subset_count()],
                    1,
                )
                .unwrap();
        }
        let bytes = prost::Message::encode_to_vec(&original.encode());
        let decoded_proto =
            <streamingpromqlpb::types::EncodedOperatorEvaluationStats as prost::Message>::decode(
                bytes.as_slice(),
            )
            .unwrap();
        let trk = tracker();
        let decoded =
            OperatorEvaluationStats::decode(&decoded_proto, &trk, SafeStats::new()).unwrap();
        assert_eq!(subset_values(&original), subset_values(&decoded), "{name}");
        assert_eq!(encoded(&original), encoded(&decoded), "{name}");
        assert!(trk.current_estimated_memory_consumption_bytes() > 0);
        let mut decoded = decoded;
        decoded.close();
        assert_eq!(
            0,
            trk.current_estimated_memory_consumption_bytes(),
            "{name}"
        );
        original.close();
    }
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_DecodingInvalidValues
fn test_operator_evaluation_stats_decoding_invalid_values() {
    let tr = range(1_000, 3_000, 1_000).encode();
    let base = streamingpromqlpb::types::EncodedSubsetStats {
        samples_processed_per_step: vec![1, 2, 3],
        samples_read_if_subsequent_step: vec![4, 5, 6],
        samples_read_if_first_step: vec![7, 8, 9],
        samples_per_node: vec![],
    };
    let mut invalid = streamingpromqlpb::types::EncodedOperatorEvaluationStats {
        time_range: tr.clone(),
        all_series: streamingpromqlpb::types::EncodedSubsetStats {
            samples_processed_per_step: vec![1, 2],
            ..base.clone()
        },
        subsets: vec![],
    };
    let trk = tracker();
    assert!(
        OperatorEvaluationStats::decode(&invalid, &trk, SafeStats::new())
            .unwrap_err()
            .to_string()
            .contains("samples processed")
    );
    invalid.all_series = base.clone();
    invalid.all_series.samples_read_if_subsequent_step = vec![4, 5];
    assert!(
        OperatorEvaluationStats::decode(&invalid, &trk, SafeStats::new())
            .unwrap_err()
            .to_string()
            .contains("samples read if subsequent step")
    );
    invalid.all_series = base.clone();
    invalid.all_series.samples_read_if_first_step = vec![7, 8];
    assert!(
        OperatorEvaluationStats::decode(&invalid, &trk, SafeStats::new())
            .unwrap_err()
            .to_string()
            .contains("samples read if first step")
    );
    invalid.all_series = base;
    invalid.subsets = vec![streamingpromqlpb::types::EncodedSubsetStats {
        samples_processed_per_step: vec![7, 8],
        samples_read_if_subsequent_step: vec![10, 11, 12],
        samples_read_if_first_step: vec![13, 14, 15],
        samples_per_node: vec![],
    }];
    assert!(
        OperatorEvaluationStats::decode(&invalid, &trk, SafeStats::new())
            .unwrap_err()
            .to_string()
            .contains("samples processed")
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_FinalizeAndComputePrometheusStats
fn test_operator_evaluation_stats_finalize_and_compute_prometheus_stats() {
    let mut s = stats(range(1_000, 3_000, 1_000), 2);
    for (i, t) in (1_000..=3_000).step_by(1_000).enumerate() {
        s.track_sample_for_instant_vector_selector(t, 100 + i as i64, &[false, false], 0)
            .unwrap();
    }
    let (samples, nodes) = s.finalize_and_compute_prometheus_stats();
    assert_eq!(303, samples.total_samples);
    assert_eq!(vec![100, 101, 102], samples.total_samples_per_step);
    assert_eq!(303, samples.samples_read);
    assert_eq!(vec![100, 101, 102], samples.samples_read_per_step);
    assert!(samples.enable_per_step_stats);
    assert_eq!(1_000, samples.interval_ms);
    assert_eq!(1_000, samples.start_timestamp_ms);
    assert!(nodes.is_empty());
    s.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_FinalizeAndComputePrometheusStats_MultiNode
fn test_operator_evaluation_stats_finalize_and_compute_prometheus_stats_multi_node() {
    let trk = tracker();
    let mut floats = FPointRingBuffer::new(trk.clone());
    let mut histograms = HPointRingBuffer::new(trk.clone());
    for t in [-3_000, -2_000, -1_000, 0] {
        floats.append(FPoint::new(t, 0.0), &trk).unwrap();
    }
    let mut s = stats(range(0, 2_000, 1_000), 0);
    s.track_samples_for_range_vector_selector(0, &floats, &histograms, -4_000, 0, false, &[], 5)
        .unwrap();
    s.track_samples_for_range_vector_selector(0, &floats, &histograms, -4_000, 0, false, &[], 6)
        .unwrap();
    s.track_samples_for_range_vector_selector(
        1_000,
        &floats,
        &histograms,
        -2_000,
        -1_000,
        false,
        &[],
        5,
    )
    .unwrap();
    s.track_samples_for_range_vector_selector(
        2_000,
        &floats,
        &histograms,
        -1_000,
        0,
        false,
        &[],
        6,
    )
    .unwrap();
    let (samples, nodes) = s.finalize_and_compute_prometheus_stats();
    assert_eq!(15, samples.total_samples);
    assert_eq!(vec![8, 3, 4], samples.total_samples_per_step);
    assert_eq!(10, samples.samples_read);
    assert_eq!(vec![8, 1, 1], samples.samples_read_per_step);
    assert_eq!(2, nodes.len());
    assert_eq!(5, nodes[0].node_id);
    assert_eq!(5, nodes[0].samples_read);
    assert_eq!(6, nodes[1].node_id);
    assert_eq!(5, nodes[1].samples_read);
    s.close();
    floats.close(&trk);
    histograms.close(&trk);
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_GetTotalSamplesProcessed
fn test_operator_evaluation_stats_get_total_samples_processed() {
    let mut s = stats(range(1_000, 3_000, 1_000), 2);
    for (i, t) in (1_000..=3_000).step_by(1_000).enumerate() {
        s.track_sample_for_instant_vector_selector(t, 100 + i as i64, &[false, false], 0)
            .unwrap();
    }
    assert_eq!(303, s.get_total_samples_processed());
    s.close();
}

struct Provider {
    stats: OperatorEvaluationStats,
    annotations: mimir_streamingpromql::types::Annotations,
    err: Option<String>,
}

impl mimir_streamingpromql::types::Operator for Provider {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        Default::default()
    }
    fn close(&mut self) {}
    fn prepare(
        &mut self,
        _: &mimir_streamingpromql::types::PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), mimir_streamingpromql::types::Error> {
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), mimir_streamingpromql::types::Error> {
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), mimir_streamingpromql::types::Error> {
        Ok(())
    }
    fn finalize(
        &mut self,
    ) -> Result<
        (
            OperatorEvaluationStats,
            mimir_streamingpromql::types::Annotations,
        ),
        mimir_streamingpromql::types::Error,
    > {
        if let Some(err) = &self.err {
            return Err(err.clone().into());
        }
        Ok((self.stats.clone(), self.annotations.clone()))
    }
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestFinalizeAndCombine_AnnotationHandling
fn test_finalize_and_combine_annotation_handling() {
    let tr = instant(0);
    let warning1 = Annotation::simple(
        mimir_streamingpromql::types::annotations::AnnotationKind::Warning,
        "warning 1",
        mimir_promql::posrange::PositionRange::new(1, 2),
    );
    let warning2 = Annotation::simple(
        mimir_streamingpromql::types::annotations::AnnotationKind::Warning,
        "warning 2",
        mimir_promql::posrange::PositionRange::new(3, 4),
    );
    let info1 = Annotation::simple(
        mimir_streamingpromql::types::annotations::AnnotationKind::Info,
        "info 1",
        mimir_promql::posrange::PositionRange::new(5, 6),
    );
    let mut annotations = mimir_streamingpromql::types::Annotations::new();
    annotations.add(warning1);
    let mut p1 = Provider {
        stats: stats(tr, 0),
        annotations,
        err: None,
    };
    let (_, combined) = finalize_and_combine(vec![&mut p1]).unwrap();
    assert_eq!(1, combined.len());

    let mut annotations = mimir_streamingpromql::types::Annotations::new();
    annotations.add(warning2);
    annotations.add(info1);
    let mut p2 = Provider {
        stats: stats(tr, 0),
        annotations: Default::default(),
        err: None,
    };
    let mut p3 = Provider {
        stats: stats(tr, 0),
        annotations,
        err: None,
    };
    let (_, combined) = finalize_and_combine(vec![&mut p2, &mut p3]).unwrap();
    assert_eq!(2, combined.len());
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_HalveCounts
fn test_operator_evaluation_stats_halve_counts() {
    let mut s = stats(range(0, 60_000, 60_000), 2);
    s.track_sample_for_instant_vector_selector(0, 100, &[true, false], 0)
        .unwrap();
    s.track_sample_for_instant_vector_selector(60_000, 200, &[false, true], 0)
        .unwrap();
    s.track_sample_for_instant_vector_selector(60_000, 300, &[true, true], 0)
        .unwrap();
    s.halve_counts();
    assert_eq!(
        [vec![50, 250], vec![50, 250], vec![50, 250]],
        subset_values(&s)
    );
    assert_eq!(
        [vec![50, 150], vec![50, 150], vec![50, 150]],
        subset_at(&s, 0)
    );
    assert_eq!([vec![0, 250], vec![0, 250], vec![0, 250]], subset_at(&s, 1));
    s.close();
}

#[test]
// Upstream: pkg/streamingpromql/types/stats_test.go::TestOperatorEvaluationStats_HalveCounts_MultiNode
fn test_operator_evaluation_stats_halve_counts_multi_node() {
    let mut s = stats(range(0, 60_000, 60_000), 2);
    s.track_sample_for_instant_vector_selector(0, 100, &[true, false], 1)
        .unwrap();
    s.track_sample_for_instant_vector_selector(60_000, 200, &[false, true], 1)
        .unwrap();
    s.track_sample_for_instant_vector_selector(60_000, 300, &[true, true], 2)
        .unwrap();
    s.halve_counts();
    assert_eq!(
        [vec![50, 250], vec![50, 250], vec![50, 250]],
        subset_values(&s)
    );
    assert_eq!(
        [vec![50, 100], vec![50, 100], vec![50, 100]],
        node_at(&s, 1)
    );
    assert_eq!([vec![0, 150], vec![0, 150], vec![0, 150]], node_at(&s, 2));
    s.close();
}
