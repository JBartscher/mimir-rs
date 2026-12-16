#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go.

use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::series_data_ring_buffer::SeriesDataRingBuffer;

#[derive(Clone, Debug, Default, PartialEq)]
struct Data {
    values: Vec<i64>,
}

fn d(value: i64) -> Data {
    Data {
        values: vec![value],
    }
}

fn empty() -> Data {
    Data::default()
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go::TestSeriesDataRingBuffer
#[test]
fn test_series_data_ring_buffer() {
    let mut buffer = SeriesDataRingBuffer::<Data>::new();
    assert_eq!(0, buffer.size());
    assert_eq!((empty(), false), buffer.remove_if_present(123));

    let (s1, s2, s3) = (d(1), d(2), d(3));
    buffer.append(s1.clone(), 120);
    buffer.append(s2.clone(), 121);
    buffer.append(s3.clone(), 122);
    assert_eq!(3, buffer.size());
    assert_eq!(s1, buffer.get(120));
    assert_eq!(s2, buffer.get(121));
    assert_eq!(s3, buffer.get(122));

    assert_eq!(s1, buffer.remove(120));
    assert_eq!(s2, buffer.get(121));
    assert_eq!(s3, buffer.get(122));
    assert_eq!(2, buffer.size());

    let s4 = d(4);
    buffer.append(s4.clone(), 123);
    assert_eq!(s4, buffer.get(123));
    assert_eq!(3, buffer.size());

    let s5 = d(5);
    buffer.append(s5.clone(), 124);
    assert_eq!(4, buffer.size());
    assert_eq!(s2, buffer.remove_first());
    assert_eq!(s3, buffer.remove_first());
    assert_eq!(s4, buffer.remove_first());
    assert_eq!(s5, buffer.remove_first());
    assert_eq!(0, buffer.size());

    let s6 = d(6);
    buffer.append(s6.clone(), 20);
    assert_eq!(1, buffer.size());
    assert_eq!(s6, buffer.get(20));
    assert_eq!((empty(), false), buffer.remove_if_present(19));
    assert_eq!((s6.clone(), true), buffer.remove_if_present(20));
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go::TestSeriesDataRingBuffer_Resizing
#[test]
fn test_series_data_ring_buffer_resizing() {
    let mut buffer = SeriesDataRingBuffer::<Data>::new();
    let (s1, s2, s3, s4) = (d(1), d(2), d(3), d(4));
    buffer.append(s1.clone(), 120);
    buffer.append(s2.clone(), 121);
    assert_eq!(2, buffer.size());
    assert_eq!(s1, buffer.remove(120));
    assert_eq!(1, buffer.size());
    buffer.append(s3.clone(), 122);
    buffer.append(s4.clone(), 123);
    assert_eq!(3, buffer.size());
    assert_eq!(s2, buffer.get(121));
    assert_eq!(s3, buffer.get(122));
    assert_eq!(s4, buffer.get(123));
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go::TestSeriesDataRingBuffer_RemovingThroughWrapAround
#[test]
fn test_series_data_ring_buffer_removing_through_wrap_around() {
    let mut buffer = SeriesDataRingBuffer::<Data>::new();
    let (s1, s2, s3, s4, s5, s6) = (d(1), d(2), d(3), d(4), d(5), d(6));
    for (idx, value) in [s1.clone(), s2.clone(), s3.clone(), s4.clone()]
        .into_iter()
        .enumerate()
    {
        buffer.append(value, 120 + idx as i64);
    }
    assert_eq!(s1, buffer.remove(120));
    assert_eq!(s2, buffer.remove(121));
    assert_eq!(s3, buffer.remove(122));
    assert_eq!(1, buffer.size());
    buffer.append(s5.clone(), 124);
    buffer.append(s6.clone(), 125);
    assert_eq!(3, buffer.size());
    assert_eq!(s4, buffer.remove(123));
    assert_eq!(s5, buffer.remove(124));
    assert_eq!(s6, buffer.remove(125));
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go::TestSeriesDataRingBuffer_NonContiguousSeries
#[test]
fn test_series_data_ring_buffer_non_contiguous_series() {
    let mut buffer = SeriesDataRingBuffer::<Data>::new();
    let (s1, s3, s4, s5, s6) = (d(1), d(3), d(4), d(5), d(6));
    buffer.append(s1.clone(), 121);
    buffer.append(s3.clone(), 123);
    buffer.append(s4.clone(), 124);
    buffer.append(s5.clone(), 125);
    buffer.append(s6.clone(), 126);
    assert_eq!(5, buffer.size());
    assert_eq!(s1, buffer.get(121));
    assert_eq!(s3, buffer.get(123));
    assert_eq!(s4, buffer.get(124));
    assert_eq!(s5, buffer.get(125));
    assert_eq!(s6, buffer.get(126));

    assert_eq!(s3, buffer.remove(123));
    assert_eq!(5, buffer.size(), "middle removal leaves a tombstone");
    assert_eq!((empty(), false), buffer.remove_if_present(123));

    assert_eq!(s1, buffer.remove(121));
    assert_eq!(3, buffer.size());
    assert_eq!(s4, buffer.get(124));
    assert_eq!(s5, buffer.get(125));
    assert_eq!(s6, buffer.get(126));

    assert_eq!(s5, buffer.remove(125));
    assert_eq!(3, buffer.size(), "middle removal leaves a tombstone");
    assert_eq!(s4, buffer.get(124));
    assert_eq!(s6, buffer.get(126));
    assert_eq!(s6, buffer.remove(126));
    assert_eq!(1, buffer.size());
    assert_eq!(s4, buffer.get(124));
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go::TestSeriesDataRingBuffer_FindElementPositionForElementIndex
#[test]
fn test_series_data_ring_buffer_find_element_position_for_element_index() {
    let mut buffer = SeriesDataRingBuffer::<Data>::new();
    for (idx, value) in [d(1), d(3), d(4), d(5), d(6)].into_iter().enumerate() {
        let element = match idx {
            0 => 121,
            1 => 123,
            _ => 123 + idx as i64 - 1,
        };
        buffer.append(value, element);
    }
    assert_eq!(Some(0), buffer.find_element_position_for_element_index(121));
    assert_eq!(Some(1), buffer.find_element_position_for_element_index(123));
    assert_eq!(Some(2), buffer.find_element_position_for_element_index(124));
    assert_eq!(Some(3), buffer.find_element_position_for_element_index(125));
    assert_eq!(Some(4), buffer.find_element_position_for_element_index(126));

    for missing in [120, 122, 127] {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.find_element_position_for_element_index(missing)
        }));
        assert!(result.is_err(), "missing index {missing} should panic");
    }

    buffer.remove(123);
    assert_eq!(Some(0), buffer.find_element_position_for_element_index(121));
    assert_eq!(Some(2), buffer.find_element_position_for_element_index(124));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        buffer.find_element_position_for_element_index(123)
    }));
    assert!(result.is_err(), "tombstoned index should panic");
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go::TestSeriesDataRingBuffer_GetIfPresent
#[test]
fn test_series_data_ring_buffer_get_if_present() {
    let mut buffer = SeriesDataRingBuffer::<Data>::new();
    let present = |buffer: &SeriesDataRingBuffer<Data>, idx: i64, expected: &Data| {
        let (value, found) = buffer.get_if_present(idx);
        assert!(found, "index {idx} should be present");
        assert_eq!(expected, &value);
    };
    let absent = |buffer: &SeriesDataRingBuffer<Data>, idx: i64| {
        let (_, found) = buffer.get_if_present(idx);
        assert!(!found, "index {idx} should not be present");
    };

    absent(&buffer, 121);
    let s1 = d(1);
    buffer.append(s1.clone(), 121);
    absent(&buffer, 120);
    present(&buffer, 121, &s1);
    absent(&buffer, 122);

    let s2 = d(2);
    buffer.append(s2.clone(), 122);
    let s3 = d(3);
    buffer.append(s3.clone(), 123);
    let s6 = d(6);
    buffer.append(s6.clone(), 126);
    absent(&buffer, 124);
    absent(&buffer, 125);
    present(&buffer, 126, &s6);
    absent(&buffer, 127);

    let s7 = d(7);
    buffer.append(s7.clone(), 127);
    present(&buffer, 127, &s7);
    absent(&buffer, 128);

    buffer.remove(122);
    present(&buffer, 121, &s1);
    absent(&buffer, 122);
    present(&buffer, 123, &s3);
    absent(&buffer, 124);
    absent(&buffer, 125);
    present(&buffer, 126, &s6);
    present(&buffer, 127, &s7);
    absent(&buffer, 128);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/series_data_ring_buffer_test.go::TestSeriesDataRingBuffer_ResizeAfterRemovalThroughWrapAround
#[test]
fn test_series_data_ring_buffer_resize_after_removal_through_wrap_around() {
    let mut buffer = SeriesDataRingBuffer::<Data>::new();
    let (s1, s2, s3, s4, s5, s6) = (d(1), d(2), d(3), d(4), d(5), d(6));
    buffer.append(s1, 121);
    buffer.append(s2, 122);
    buffer.append(s3.clone(), 123);
    buffer.append(s4, 124);
    buffer.remove(121);
    buffer.remove(122);
    buffer.append(s5, 125);
    buffer.append(s6.clone(), 126);
    buffer.remove(124);
    buffer.remove(125);
    buffer.remove(123);

    for (idx, value) in [d(7), d(8), d(9), d(10)].into_iter().enumerate() {
        buffer.append(value, 127 + idx as i64);
    }
    for (idx, expected) in [
        (126, s6),
        (127, d(7)),
        (128, d(8)),
        (129, d(9)),
        (130, d(10)),
    ] {
        let (value, found) = buffer.get_if_present(idx);
        assert!(found);
        assert_eq!(expected, value);
    }
}
