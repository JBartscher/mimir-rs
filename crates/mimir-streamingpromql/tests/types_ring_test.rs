#![allow(clippy::unwrap_used)]
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::types::{FPoint, FPointRingBuffer, HPoint, HPointRingBuffer};
use mimir_tsdb::chunkenc::FloatHistogram;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn fp(t: i64) -> FPoint {
    FPoint::new(t, t as f64 * 100.0)
}

fn hp(t: i64) -> HPoint {
    HPoint::new(
        t,
        Some(Arc::new(FloatHistogram {
            count: t as f64 * 100.0,
            ..FloatHistogram::default()
        })),
    )
}

fn fpoints(buffer: &mut FPointRingBuffer) -> Vec<FPoint> {
    let mut out = Vec::new();
    buffer
        .view_until_searching_forwards(i64::MAX, None)
        .for_each(|p| out.push(p));
    out
}

fn hpoints(buffer: &mut HPointRingBuffer) -> Vec<HPoint> {
    let mut out = Vec::new();
    buffer
        .view_until_searching_forwards(i64::MAX, None)
        .for_each(|p| out.push(p));
    out
}

fn assert_f(buffer: &mut FPointRingBuffer, expected: &[FPoint]) {
    assert_eq!(expected, fpoints(buffer));
    let mut backwards = Vec::new();
    buffer
        .view_until_searching_backwards(i64::MAX, None)
        .for_each(|p| backwards.push(p));
    assert_eq!(expected, backwards);
}

fn assert_h(buffer: &mut HPointRingBuffer, expected: &[HPoint]) {
    assert_eq!(expected, hpoints(buffer));
    let mut backwards = Vec::new();
    buffer
        .view_until_searching_backwards(i64::MAX, None)
        .for_each(|p| backwards.push(p));
    assert_eq!(expected, backwards);
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer
#[test]
fn test_ring_buffer() {
    let tr = tracker();
    let points: Vec<FPoint> = (1..=9).map(fp).collect();
    let mut buf = FPointRingBuffer::new(tr.clone());
    buf.discard_points_at_or_before(0);
    assert_f(&mut buf, &[]);
    for p in &points[..2] {
        buf.append(*p, &tr).unwrap();
    }
    assert_f(&mut buf, &points[..2]);
    buf.discard_points_at_or_before(1);
    assert_f(&mut buf, &points[1..2]);
    buf.append(points[2], &tr).unwrap();
    buf.discard_points_at_or_before(3);
    assert_f(&mut buf, &[]);
    for p in &points[3..7] {
        buf.append(*p, &tr).unwrap();
    }
    assert_f(&mut buf, &points[3..7]);
    buf.reset();
    buf.append(points[8], &tr).unwrap();
    assert_f(&mut buf, &points[8..]);
    let mut used = Vec::with_capacity(16);
    used.extend_from_slice(&points);
    let tr_used = tracker();
    tr_used
        .increase_memory_consumption_by_source(
            16 * mimir_streamingpromql::types::F_POINT_SIZE,
            mimir_proto::client::streaming::MemoryConsumptionSource::FPointSlices,
        )
        .unwrap();
    let mut buf_used = FPointRingBuffer::new(tr_used.clone());
    buf_used.use_points(used, &tr_used).unwrap();
    assert_f(&mut buf_used, &points);
    buf_used.discard_points_at_or_before(4);
    assert_f(&mut buf_used, &points[4..]);
    buf_used.release(&tr_used);
    assert_f(&mut buf_used, &[]);

    let tr2 = tracker();
    let mut buf2 = FPointRingBuffer::new(tr2.clone());
    let mut subslice = Vec::with_capacity(8);
    subslice.extend_from_slice(&points[4..]);
    tr2.increase_memory_consumption_by_source(
        8 * mimir_streamingpromql::types::F_POINT_SIZE,
        mimir_proto::client::streaming::MemoryConsumptionSource::FPointSlices,
    )
    .unwrap();
    buf2.use_points(subslice, &tr2).unwrap();
    assert_f(&mut buf2, &points[4..]);
    buf2.release(&tr2);
    let mut bad = Vec::with_capacity(15);
    bad.push(fp(1));
    assert!(buf
        .use_points(bad, &tr)
        .unwrap_err()
        .to_string()
        .contains("capacity must be a power of two"));

    let hpoints_input: Vec<HPoint> = (1..=9).map(hp).collect();
    let mut hbuf = HPointRingBuffer::new(tr.clone());
    for p in &hpoints_input[..7] {
        hbuf.append(p.clone(), &tr).unwrap();
    }
    assert_h(&mut hbuf, &hpoints_input[..7]);
    hbuf.discard_points_at_or_before(2);
    assert_h(&mut hbuf, &hpoints_input[2..7]);
    hbuf.remove_first();
    assert_h(&mut hbuf, &hpoints_input[3..7]);
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_DiscardPointsBefore_ThroughWrapAround
#[test]
fn test_ring_buffer_discard_points_before_through_wrap_around() {
    let tr = tracker();
    let points: Vec<FPoint> = (1..=6).map(fp).collect();
    let mut buf = FPointRingBuffer::new(tr.clone());
    for p in &points[..4] {
        buf.append(*p, &tr).unwrap();
    }
    assert_eq!(4, buf.points().len());
    buf.discard_points_at_or_before(2);
    buf.append(points[4], &tr).unwrap();
    buf.append(points[5], &tr).unwrap();
    assert_eq!(4, buf.points().len());
    buf.discard_points_at_or_before(3);
    assert_f(&mut buf, &points[3..]);
    assert_eq!(3, buf.first_index());
    buf.discard_points_at_or_before(5);
    assert_f(&mut buf, &points[5..]);
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_RemoveLastPoint
#[test]
fn test_ring_buffer_remove_last_point() {
    let tr = tracker();
    let points: Vec<HPoint> = (1..=6).map(hp).collect();
    let mut buf = HPointRingBuffer::new(tr.clone());
    for p in &points[..2] {
        buf.append(p.clone(), &tr).unwrap();
    }
    let idx = buf.next_point(&tr).unwrap();
    buf.points_mut()[idx] = points[2].clone();
    assert_h(&mut buf, &points[..3]);
    buf.remove_last_point();
    assert_h(&mut buf, &points[..2]);
    buf.remove_last_point();
    buf.remove_last_point();
    assert_h(&mut buf, &[]);
    assert_eq!(0, buf.first_index());

    for p in &points[..4] {
        buf.append(p.clone(), &tr).unwrap();
    }
    buf.discard_points_at_or_before(2);
    let idx = buf.next_point(&tr).unwrap();
    buf.points_mut()[idx] = points[4].clone();
    assert_h(&mut buf, &points[2..5]);
    buf.remove_last_point();
    assert_h(&mut buf, &points[2..4]);
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_ViewUntilWithExistingView
#[test]
fn test_ring_buffer_view_until_with_existing_view() {
    let tr = tracker();
    let mut fbuf = FPointRingBuffer::new(tr.clone());
    for t in 1..=4 {
        fbuf.append(fp(t), &tr).unwrap();
    }
    let view = fbuf.view_until_searching_forwards(2, None);
    assert_eq!(2, view.count());
    assert_eq!(fp(2), view.last().unwrap());
    let view = fbuf.view_until_searching_forwards(1, Some(view));
    assert_eq!(1, view.count());
    assert_eq!(fp(1), view.first());
    let view = fbuf.view_until_searching_backwards(3, Some(view));
    assert_eq!(3, view.count());
    assert_eq!(fp(3), view.last().unwrap());

    let mut hbuf = HPointRingBuffer::new(tr.clone());
    for t in 1..=4 {
        hbuf.append(hp(t), &tr).unwrap();
    }
    let view = hbuf.view_until_searching_forwards(2, None);
    assert_eq!(2, view.count());
    let view = hbuf.view_until_searching_forwards(1, Some(view));
    assert_eq!(1, view.count());
    let view = hbuf.view_until_searching_backwards(3, Some(view));
    assert_eq!(3, view.count());
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_ViewBetweenSearchingBackwards
#[test]
fn test_ring_buffer_view_between_searching_backwards() {
    let tr = tracker();
    let mut buf = FPointRingBuffer::new(tr.clone());
    for t in 1..=7 {
        buf.append(fp(t), &tr).unwrap();
    }
    buf.remove_first();
    buf.remove_first();
    buf.append(fp(8), &tr).unwrap();
    buf.append(fp(9), &tr).unwrap();
    let mut view = buf.view_between_searching_backwards(2, 3, None);
    assert_eq!(vec![fp(3)], view.points().0.to_vec());
    view = buf.view_between_searching_backwards(1, 5, Some(view));
    let mut points = view.points().0.to_vec();
    points.extend_from_slice(view.points().1);
    assert_eq!(vec![fp(3), fp(4), fp(5)], points);
    view = buf.view_between_searching_backwards(3, 3, Some(view));
    assert_eq!(0, view.count());
    view = buf.view_between_searching_backwards(7, 9, Some(view));
    let mut points = view.points().0.to_vec();
    points.extend_from_slice(view.points().1);
    assert_eq!(vec![fp(8), fp(9)], points);
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_FPointView_Cloning
#[test]
fn test_ring_buffer_fpoint_view_cloning() {
    let tr = tracker();
    let mut buf = FPointRingBuffer::new(tr.clone());
    buf.append(fp(0), &tr).unwrap();
    buf.append(fp(1), &tr).unwrap();
    let view = buf.view_until_searching_backwards(2, None);
    let (cloned_view, _cloned_buffer) = view.clone_view(&tr).unwrap();
    assert_eq!(view.count(), cloned_view.count());
    assert_eq!(
        view.copy_points_untracked().unwrap(),
        cloned_view.copy_points_untracked().unwrap()
    );
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_HPointView_Cloning
#[test]
fn test_ring_buffer_hpoint_view_cloning() {
    let tr = tracker();
    let mut buf = HPointRingBuffer::new(tr.clone());
    buf.append(hp(0), &tr).unwrap();
    buf.append(hp(1), &tr).unwrap();
    let view = buf.view_until_searching_backwards(2, None);
    let (cloned_view, _cloned_buffer) = view.clone_view(&tr).unwrap();
    assert_eq!(view.count(), cloned_view.count());
    let original = view.points();
    let cloned = cloned_view.points();
    assert_eq!(original.0[0].t, cloned.0[0].t);
    assert!(!Arc::ptr_eq(
        original.0[0].h.as_ref().unwrap(),
        cloned.0[0].h.as_ref().unwrap()
    ));
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestFPointRingBuffer_RemoveLast
#[test]
fn test_fpoint_ring_buffer_remove_last() {
    for (input, expected) in [
        (vec![], vec![]),
        (vec![fp(10)], vec![]),
        (vec![fp(10), fp(20)], vec![fp(10)]),
    ] {
        let tr = tracker();
        let mut buf = FPointRingBuffer::new(tr.clone());
        let mut input = input;
        buf.use_points(std::mem::take(&mut input), &tr).unwrap();
        buf.remove_last();
        assert_f(&mut buf, &expected);
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestFPointRingBuffer_RemoveFirst
#[test]
fn test_fpoint_ring_buffer_remove_first() {
    for (input, expected) in [
        (vec![], vec![]),
        (vec![fp(10)], vec![]),
        (vec![fp(10), fp(20)], vec![fp(20)]),
    ] {
        let tr = tracker();
        let mut buf = FPointRingBuffer::new(tr.clone());
        buf.use_points(input, &tr).unwrap();
        buf.remove_first();
        assert_f(&mut buf, &expected);
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestFPointRingBuffer_ReplaceLast
#[test]
fn test_fpoint_ring_buffer_replace_last() {
    let tr = tracker();
    let mut empty = FPointRingBuffer::new(tr.clone());
    assert!(empty
        .replace_last(fp(10), &tr)
        .unwrap_err()
        .to_string()
        .contains("tail"));
    let mut buf = FPointRingBuffer::new(tr.clone());
    buf.use_points(vec![fp(10), fp(20)], &tr).unwrap();
    buf.replace_last(fp(30), &tr).unwrap();
    assert_f(&mut buf, &[fp(10), fp(30)]);
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestFPointRingBuffer_ReplaceFirst
#[test]
fn test_fpoint_ring_buffer_replace_first() {
    let tr = tracker();
    let mut empty = FPointRingBuffer::new(tr.clone());
    assert!(empty
        .replace_first(fp(10), &tr)
        .unwrap_err()
        .to_string()
        .contains("head"));
    let mut buf = FPointRingBuffer::new(tr.clone());
    buf.use_points(vec![fp(10), fp(20)], &tr).unwrap();
    buf.replace_first(fp(5), &tr).unwrap();
    assert_f(&mut buf, &[fp(5), fp(20)]);
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestFPointRingBuffer_AppendSlice
#[test]
fn test_fpoint_ring_buffer_append_slice() {
    let cases: Vec<(Vec<FPoint>, Vec<FPoint>, Vec<FPoint>)> = vec![
        (vec![], vec![], vec![]),
        (vec![fp(10)], vec![], vec![fp(10)]),
        (
            vec![fp(10), fp(20), fp(30)],
            vec![],
            vec![fp(10), fp(20), fp(30)],
        ),
        (
            vec![fp(30)],
            vec![fp(10), fp(20)],
            vec![fp(10), fp(20), fp(30)],
        ),
        (
            vec![fp(50), fp(60), fp(70)],
            vec![fp(10), fp(20), fp(30), fp(40)],
            vec![fp(10), fp(20), fp(30), fp(40), fp(50), fp(60), fp(70)],
        ),
    ];
    for (append, initial, expected) in cases {
        let tr = tracker();
        let mut buf = FPointRingBuffer::new(tr.clone());
        if !initial.is_empty() {
            buf.use_points(initial, &tr).unwrap();
        }
        buf.append_slice(&append, &tr).unwrap();
        assert_f(&mut buf, &expected);
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestFPointRingBuffer_AppendAtStart
#[test]
fn test_fpoint_ring_buffer_append_at_start() {
    let tr = tracker();
    let mut buf = FPointRingBuffer::new(tr.clone());
    buf.append_at_start(fp(10), &tr).unwrap();
    assert_eq!(1, buf.size());
    assert_eq!(0, buf.first_index());
    buf.append_at_start(fp(9), &tr).unwrap();
    assert_eq!(2, buf.size());
    assert_eq!(1, buf.first_index());
    buf.append_at_start(fp(8), &tr).unwrap();
    assert_eq!(3, buf.size());
    assert_eq!(0, buf.first_index());
    assert_eq!(fp(8), buf.point_at(0));
    buf.append_at_start(fp(7), &tr).unwrap();
    assert_eq!(3, buf.first_index());
    buf.append_at_start(fp(6), &tr).unwrap();
    assert_eq!(0, buf.first_index());
    assert_f(&mut buf, &[fp(6), fp(7), fp(8), fp(9), fp(10)]);
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestFPointRingBuffer_AppendSlice_Alignment
#[test]
fn test_fpoint_ring_buffer_append_slice_alignment() {
    let tr = tracker();
    let mut buf = FPointRingBuffer::new(tr.clone());
    buf.append_at_start(fp(10), &tr).unwrap();
    buf.append_at_start(fp(5), &tr).unwrap();
    buf.append_slice(&[fp(20), fp(30), fp(40)], &tr).unwrap();
    assert_f(&mut buf, &[fp(5), fp(10), fp(20), fp(30), fp(40)]);
    assert_eq!(0, buf.first_index());
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestFPointRingBuffer_AppendSlice_SizeLessThanFirstIndex
#[test]
fn test_fpoint_ring_buffer_append_slice_size_less_than_first_index() {
    let tr = tracker();
    let mut buf = FPointRingBuffer::new(tr.clone());
    for t in [10, 20, 30, 40] {
        buf.append(fp(t), &tr).unwrap();
    }
    buf.remove_last();
    buf.append_at_start(fp(5), &tr).unwrap();
    assert_eq!(3, buf.first_index());
    buf.remove_last();
    buf.remove_last();
    buf.remove_last();
    assert_eq!(1, buf.size());
    buf.append_slice(&[fp(50), fp(60), fp(70), fp(80)], &tr)
        .unwrap();
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_CountUntil
#[test]
fn test_ring_buffer_count_until() {
    let tr = tracker();
    let mut fbuf = FPointRingBuffer::new(tr.clone());
    let mut hbuf = HPointRingBuffer::new(tr.clone());
    for t in [10, 20, 30, 40] {
        fbuf.append(fp(t), &tr).unwrap();
        hbuf.append(hp(t), &tr).unwrap();
    }
    for (until, expected) in [
        (0, 0),
        (5, 0),
        (10, 1),
        (15, 1),
        (20, 2),
        (30, 3),
        (40, 4),
        (45, 4),
    ] {
        assert_eq!(expected, fbuf.count_until(until));
        assert_eq!(expected, hbuf.count_until(until));
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_CountBetween
#[test]
fn test_ring_buffer_count_between() {
    let tr = tracker();
    let mut fbuf = FPointRingBuffer::new(tr.clone());
    let mut hbuf = HPointRingBuffer::new(tr.clone());
    for t in [10, 20, 30, 40] {
        fbuf.append(fp(t), &tr).unwrap();
        hbuf.append(hp(t), &tr).unwrap();
    }
    for (min_t, max_t, expected) in [
        (0, 0, 0),
        (0, 100, 4),
        (0, 40, 4),
        (9, 40, 4),
        (10, 40, 3),
        (5, 10, 1),
        (5, 20, 2),
        (15, 20, 1),
        (31, 40, 1),
        (40, 40, 0),
        (41, 100, 0),
    ] {
        assert_eq!(expected, fbuf.count_between(min_t, max_t));
        assert_eq!(expected, hbuf.count_between(min_t, max_t));
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestHPointRingBuffer_EquivalentFloatSampleCountUntil
#[test]
fn test_hpoint_ring_buffer_equivalent_float_sample_count_until() {
    let tr = tracker();
    let mut buf = HPointRingBuffer::new(tr.clone());
    for t in [10, 20, 30, 40] {
        buf.append(hp(t), &tr).unwrap();
    }
    let one = mimir_streamingpromql::types::ring::equivalent_float_sample_count(Some(
        &FloatHistogram::default(),
    ));
    for (until, count) in [
        (0, 0),
        (5, 0),
        (10, 1),
        (15, 1),
        (20, 2),
        (30, 3),
        (40, 4),
        (45, 4),
    ] {
        assert_eq!(count * one, buf.equivalent_float_sample_count_until(until));
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestHPointRingBuffer_EquivalentFloatSampleCountBetween
#[test]
fn test_hpoint_ring_buffer_equivalent_float_sample_count_between() {
    let tr = tracker();
    let mut buf = HPointRingBuffer::new(tr.clone());
    for t in [10, 20, 30, 40] {
        buf.append(hp(t), &tr).unwrap();
    }
    let one = mimir_streamingpromql::types::ring::equivalent_float_sample_count(Some(
        &FloatHistogram::default(),
    ));
    for (min_t, max_t, count) in [
        (0, 0, 0),
        (0, 100, 4),
        (0, 40, 4),
        (9, 40, 4),
        (10, 40, 3),
        (5, 10, 1),
        (5, 20, 2),
        (15, 20, 1),
        (31, 40, 1),
        (40, 40, 0),
        (41, 100, 0),
    ] {
        assert_eq!(
            count * one,
            buf.equivalent_float_sample_count_between(min_t, max_t)
        );
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBuffer_CountAndLast
#[test]
fn test_ring_buffer_count_and_last() {
    let tr = tracker();
    let mut fbuf = FPointRingBuffer::new(tr.clone());
    let mut hbuf = HPointRingBuffer::new(tr.clone());
    assert_eq!(0, fbuf.count());
    assert_eq!(0, hbuf.count());
    for t in [10, 20, 30, 40] {
        fbuf.append(fp(t), &tr).unwrap();
        hbuf.append(hp(t), &tr).unwrap();
        assert_eq!(t / 10, fbuf.count() as i64);
        assert_eq!(t / 10, hbuf.count() as i64);
        assert_eq!(fp(t), fbuf.last());
        assert_eq!(hp(t), hbuf.last());
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestHPointRingBufferView_UnsafePointsInIndexRange
#[test]
fn test_hpoint_ring_buffer_view_points_in_index_range() {
    let tr = tracker();
    let points: Vec<HPoint> = (1..=6).map(hp).collect();
    let mut buf = HPointRingBuffer::new(tr.clone());
    for p in &points {
        buf.append(p.clone(), &tr).unwrap();
    }
    let view = buf.view_until_searching_forwards(i64::MAX, None);
    let (_, tail) = view.points();
    assert!(tail.is_empty());
    for first in 0..view.count() {
        for last in first..view.count() {
            let (head, tail) = view.points_in_index_range(first, last);
            let mut combined = head.to_vec();
            combined.extend_from_slice(tail);
            let expected: Vec<HPoint> = (first..=last).map(|idx| view.point_at(idx)).collect();
            assert_eq!(expected, combined);
        }
    }

    let mut buf = HPointRingBuffer::new(tr.clone());
    for p in &points[..4] {
        buf.append(p.clone(), &tr).unwrap();
    }
    buf.discard_points_at_or_before(2);
    buf.append(points[4].clone(), &tr).unwrap();
    buf.append(points[5].clone(), &tr).unwrap();
    let view = buf.view_until_searching_forwards(i64::MAX, None);
    let (head, tail) = view.points();
    assert!(!head.is_empty());
    assert!(!tail.is_empty());
    for first in 0..view.count() {
        for last in first..view.count() {
            let (head, tail) = view.points_in_index_range(first, last);
            let mut combined = head.to_vec();
            combined.extend_from_slice(tail);
            let expected: Vec<HPoint> = (first..=last).map(|idx| view.point_at(idx)).collect();
            assert_eq!(expected, combined);
        }
    }
}

// Upstream: pkg/streamingpromql/types/ring_buffer_test.go::TestRingBufferView_IsDirty
#[test]
fn test_ring_buffer_view_is_dirty() {
    let tr = tracker();
    let mut fbuf = FPointRingBuffer::new(tr.clone());
    let mut hbuf = HPointRingBuffer::new(tr.clone());
    let fview = fbuf.view_all(None);
    let hview = hbuf.view_all(None);
    assert!(!fview.is_dirty());
    assert!(!hview.is_dirty());
    for t in (10..90).step_by(10) {
        fbuf.append(fp(t), &tr).unwrap();
        hbuf.append(hp(t), &tr).unwrap();
    }
    assert!(fview.is_dirty());
    assert!(hview.is_dirty());

    let fview = fbuf.view_all(None);
    fbuf.discard_points_at_or_before(30);
    assert!(fview.is_dirty());
    let fview = fbuf.view_all(None);
    fbuf.remove_last();
    assert!(fview.is_dirty());
    let fview = fbuf.view_all(None);
    fbuf.remove_first();
    assert!(fview.is_dirty());
    let fview = fbuf.view_all(None);
    fbuf.reset();
    assert!(fview.is_dirty());
    let fview = fbuf.view_all(None);
    fbuf.use_points(Vec::with_capacity(16), &tr).unwrap();
    assert!(fview.is_dirty());
}
