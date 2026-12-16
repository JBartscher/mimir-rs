// Upstream: pkg/streamingpromql/operators/functions/extended_histogram_rate_test.go::TestInterpolateHistograms
// Upstream: pkg/streamingpromql/operators/functions/extended_histogram_rate_test.go::TestNativeHistogramErrorToAnnotation
// Upstream: pkg/streamingpromql/operators/functions/extended_histogram_rate_test.go::TestAddHistogramWithAnnotations
// Upstream: pkg/streamingpromql/operators/functions/extended_histogram_rate_test.go::TestSubHistogramWithAnnotations
// Upstream: pkg/streamingpromql/operators/functions/extended_histogram_rate_test.go::TestValidateHistogramRange
// Upstream: pkg/streamingpromql/operators/functions/extended_histogram_rate_test.go::TestCorrectForCounterResetsHistogram
// Upstream: pkg/streamingpromql/operators/functions/extended_histogram_rate_test.go::TestExtendedHistogramRate

use std::sync::Arc;

use mimir_streamingpromql::operators::functions::common::EmitAnnotation;
use mimir_streamingpromql::operators::functions::extended_histogram_rate::{
    add_histogram_with_annotations, interpolate_histograms, sub_histogram_with_annotations,
    validate_histogram_range,
};
use mimir_streamingpromql::operators::functions::native_histograms::native_histogram_error_result;
use mimir_streamingpromql::types::ring::{HPointRingBuffer, HPointRingBufferView};
use mimir_streamingpromql::types::{HPoint, HSlices};
use mimir_tsdb::chunkenc::{
    CounterResetHint, FloatHistogram, HistogramErrorKind, HistogramValidationError,
    CUSTOM_BUCKETS_SCHEMA,
};

fn exp_hist(count: f64, sum: f64, hint: CounterResetHint) -> FloatHistogram {
    FloatHistogram {
        schema: 0,
        count,
        sum,
        counter_reset_hint: hint,
        ..FloatHistogram::default()
    }
}

fn custom_hist(count: f64, sum: f64, hint: CounterResetHint) -> FloatHistogram {
    FloatHistogram {
        schema: CUSTOM_BUCKETS_SCHEMA,
        custom_values: vec![1.0],
        count,
        sum,
        counter_reset_hint: hint,
        ..FloatHistogram::default()
    }
}

fn view(points: Vec<HPoint>) -> (HPointRingBuffer, HPointRingBufferView) {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut buffer = HPointRingBuffer::new(tracker);
    for p in points {
        buffer
            .append(p, &MemoryConsumptionTracker::unlimited())
            .unwrap();
    }
    let view = buffer.view_all(None);
    (buffer, view)
}

#[allow(clippy::type_complexity)]
fn record() -> (
    Arc<std::sync::Mutex<Vec<String>>>,
    Box<EmitAnnotation<'static>>,
) {
    let msgs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let out = Arc::clone(&msgs);
    let emit: mimir_streamingpromql::types::functions::EmitAnnotationFunc = Box::new(
        move |generator: Box<
            dyn Fn(&str, mimir_promql::PositionRange) -> mimir_streamingpromql::types::Annotation
                + Send
                + Sync,
        >| {
            out.lock()
                .unwrap()
                .push(generator("test", mimir_promql::PositionRange::default()).message);
        },
    )
        as Box<EmitAnnotation>;
    (msgs, emit)
}

use mimir_proto::client::streaming::MemoryConsumptionTracker;

#[test]
fn test_interpolate_histograms() {
    let (msgs, emit) = record();
    let h = interpolate_histograms(
        &exp_hist(10.0, 100.0, CounterResetHint::UnknownCounterReset),
        0,
        &exp_hist(20.0, 200.0, CounterResetHint::UnknownCounterReset),
        10,
        5,
        false,
        &emit,
    )
    .unwrap();
    assert_eq!(h.count, 15.0);
    assert_eq!(h.sum, 150.0);
    assert!(msgs.lock().unwrap().is_empty());
}

#[test]
fn test_native_histogram_error_to_annotation() {
    let (msgs, emit) = record();
    native_histogram_error_result(
        HistogramValidationError::sentinel(HistogramErrorKind::IncompatibleSchema),
        &emit,
    )
    .unwrap();
    assert!(msgs.lock().unwrap()[0].contains("mix of histograms with exponential and custom"));
}

#[test]
fn test_add_histogram_with_annotations() {
    let (msgs, emit) = record();
    let mut base = exp_hist(10.0, 100.0, CounterResetHint::UnknownCounterReset);
    let other = exp_hist(5.0, 50.0, CounterResetHint::UnknownCounterReset);
    assert!(add_histogram_with_annotations(&mut base, &other, &emit).unwrap());
    assert_eq!(base.count, 15.0);
    assert_eq!(base.sum, 150.0);
    assert!(msgs.lock().unwrap().is_empty());

    let mut base = exp_hist(10.0, 100.0, CounterResetHint::UnknownCounterReset);
    let other = custom_hist(5.0, 50.0, CounterResetHint::UnknownCounterReset);
    assert!(!add_histogram_with_annotations(&mut base, &other, &emit).unwrap());
    assert_eq!(msgs.lock().unwrap().len(), 1);
}

#[test]
fn test_sub_histogram_with_annotations() {
    let (msgs, emit) = record();
    let mut base = exp_hist(15.0, 150.0, CounterResetHint::UnknownCounterReset);
    let other = exp_hist(5.0, 50.0, CounterResetHint::UnknownCounterReset);
    assert!(sub_histogram_with_annotations(&mut base, &other, &emit).unwrap());
    assert_eq!(base.count, 10.0);
    assert_eq!(base.sum, 100.0);
    assert!(msgs.lock().unwrap().is_empty());
}

#[test]
fn test_validate_histogram_range() {
    let (msgs, emit) = record();
    let (_b, v) = view(vec![
        HPoint::new(
            0,
            Some(Arc::new(exp_hist(
                10.0,
                100.0,
                CounterResetHint::UnknownCounterReset,
            ))),
        ),
        HPoint::new(
            10,
            Some(Arc::new(exp_hist(
                20.0,
                200.0,
                CounterResetHint::UnknownCounterReset,
            ))),
        ),
    ]);
    assert!(validate_histogram_range(
        &HSlices::from(&v),
        0,
        v.count() - 1,
        true,
        &emit
    ));
    assert!(msgs.lock().unwrap().is_empty());
}

#[test]
fn test_correct_for_counter_resets_histogram() {
    use mimir_streamingpromql::operators::functions::extended_histogram_rate::correct_for_counter_resets_histogram;
    let (msgs, emit) = record();
    let (_b, v) = view(vec![
        HPoint::new(
            0,
            Some(Arc::new(exp_hist(
                10.0,
                100.0,
                CounterResetHint::NotCounterReset,
            ))),
        ),
        HPoint::new(
            10,
            Some(Arc::new(exp_hist(
                3.0,
                30.0,
                CounterResetHint::CounterReset,
            ))),
        ),
        HPoint::new(
            20,
            Some(Arc::new(exp_hist(
                8.0,
                80.0,
                CounterResetHint::NotCounterReset,
            ))),
        ),
    ]);
    let (correction, ok) = correct_for_counter_resets_histogram(
        &HSlices::from(&v),
        0,
        2,
        v.point_at(0).h.as_deref().unwrap(),
        v.point_at(2).h.as_deref().unwrap(),
        0,
        false,
        &emit,
    )
    .unwrap();
    assert!(ok);
    assert_eq!(correction.unwrap().count, 10.0);
    assert!(msgs.lock().unwrap().is_empty());
}

#[test]
fn test_extended_histogram_rate() {
    use mimir_streamingpromql::operators::functions::extended_histogram_rate::extended_histogram_rate;
    let (_msgs, emit) = record();
    let (_b, v) = view(vec![
        HPoint::new(
            0,
            Some(Arc::new(exp_hist(
                10.0,
                100.0,
                CounterResetHint::UnknownCounterReset,
            ))),
        ),
        HPoint::new(
            10,
            Some(Arc::new(exp_hist(
                30.0,
                300.0,
                CounterResetHint::UnknownCounterReset,
            ))),
        ),
    ]);
    let result =
        extended_histogram_rate(&HSlices::from(&v), 0, 10, 0.01, true, false, false, &emit)
            .unwrap()
            .unwrap();
    assert_eq!(result.count, 20.0);
    assert_eq!(result.sum, 200.0);
    assert_eq!(result.counter_reset_hint, CounterResetHint::GaugeType);
}
