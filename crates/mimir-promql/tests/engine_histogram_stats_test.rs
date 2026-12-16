#![allow(clippy::unwrap_used)]
//! Ported from github.com/prometheus/prometheus/promql/histogram_stats_iterator_test.go

use mimir_promql::engine::histogram_stats::HistogramStatsIterator;
use mimir_promql::engine::storage::{ChunkIterator, Sample, SampleValueKind};
use mimir_tsdb::chunkenc::{
    is_stale_nan, stale_nan, CounterResetHint, FloatHistogram, Histogram, HistogramSpan,
};

fn generate_test_histogram(i: i64, hint: CounterResetHint) -> Histogram {
    Histogram {
        counter_reset_hint: hint,
        count: 12 + (i as u64) * 9,
        zero_count: 2 + (i as u64),
        zero_threshold: 0.001,
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![i + 1, 1, -1, 0],
        negative_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![i + 1, 1, -1, 0],
        ..Default::default()
    }
}

struct HistogramIterator {
    histograms: Vec<Histogram>,
    i: isize,
}

impl HistogramIterator {
    fn new(histograms: Vec<Histogram>) -> Self {
        Self { histograms, i: -1 }
    }
}

impl ChunkIterator for HistogramIterator {
    fn next(&mut self) -> SampleValueKind {
        self.i += 1;
        if self.i < self.histograms.len() as isize {
            SampleValueKind::Histogram
        } else {
            SampleValueKind::None
        }
    }

    fn seek(&mut self, _t: i64) -> SampleValueKind {
        panic!("not implemented")
    }

    fn at(&self) -> Sample {
        Sample {
            t: 0,
            st: 0,
            f: 0.0,
            h: Some(self.histograms[self.i as usize].clone()),
            fh: None,
        }
    }

    fn at_histogram(&self) -> Option<Histogram> {
        Some(self.histograms[self.i as usize].clone())
    }

    fn at_float_histogram(&self) -> Option<FloatHistogram> {
        Some(self.histograms[self.i as usize].to_float())
    }
}

fn check(
    stats_iterator: &mut HistogramStatsIterator,
    histograms: &[Histogram],
    expected_hints: &[CounterResetHint],
) {
    let mut decoded = Vec::new();
    while stats_iterator.next() != SampleValueKind::None {
        let (t1, h1) = stats_iterator.at_float_histogram();
        // Call AtFloatHistogram again to check for idempotency.
        let (t2, h2) = stats_iterator.at_float_histogram();
        assert_eq!(t1, t2);
        assert!(h1.prom_equals(&h2));
        decoded.push(h1);
    }
    assert_eq!(None, stats_iterator.err());

    for (i, expected_hint) in expected_hints.iter().enumerate() {
        assert_eq!(*expected_hint, decoded[i].counter_reset_hint, "case {i}");
        let fh = histograms[i].to_float();
        if is_stale_nan(fh.sum) {
            assert!(is_stale_nan(decoded[i].sum), "case {i}");
            assert_eq!(0.0, decoded[i].count, "case {i}");
        } else {
            assert_eq!(fh.count, decoded[i].count, "case {i}");
            assert_eq!(fh.sum, decoded[i].sum, "case {i}");
        }
    }
}

fn stale_histogram() -> Histogram {
    Histogram {
        sum: stale_nan(),
        ..Default::default()
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/histogram_stats_iterator_test.go::TestHistogramStatsDecoding
fn test_histogram_stats_decoding() {
    let cases: Vec<(&str, Vec<Histogram>, Vec<CounterResetHint>)> = vec![
        (
            "unknown counter reset for later sample triggers detection",
            vec![
                generate_test_histogram(0, CounterResetHint::NotCounterReset),
                generate_test_histogram(1, CounterResetHint::UnknownCounterReset),
                generate_test_histogram(2, CounterResetHint::CounterReset),
                generate_test_histogram(2, CounterResetHint::UnknownCounterReset),
            ],
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::NotCounterReset,
                CounterResetHint::CounterReset,
                CounterResetHint::NotCounterReset,
            ],
        ),
        (
            "unknown counter reset for first sample does not trigger detection",
            vec![
                generate_test_histogram(0, CounterResetHint::UnknownCounterReset),
                generate_test_histogram(1, CounterResetHint::UnknownCounterReset),
                generate_test_histogram(2, CounterResetHint::CounterReset),
                generate_test_histogram(2, CounterResetHint::UnknownCounterReset),
            ],
            vec![
                CounterResetHint::UnknownCounterReset,
                CounterResetHint::NotCounterReset,
                CounterResetHint::CounterReset,
                CounterResetHint::NotCounterReset,
            ],
        ),
        (
            "stale sample before unknown reset hint",
            vec![
                generate_test_histogram(0, CounterResetHint::NotCounterReset),
                generate_test_histogram(1, CounterResetHint::UnknownCounterReset),
                stale_histogram(),
                generate_test_histogram(1, CounterResetHint::UnknownCounterReset),
            ],
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::NotCounterReset,
                CounterResetHint::UnknownCounterReset,
                CounterResetHint::NotCounterReset,
            ],
        ),
        (
            "unknown counter reset at the beginning",
            vec![generate_test_histogram(
                1,
                CounterResetHint::UnknownCounterReset,
            )],
            vec![CounterResetHint::UnknownCounterReset],
        ),
        (
            "detect real counter reset",
            vec![
                generate_test_histogram(2, CounterResetHint::UnknownCounterReset),
                generate_test_histogram(1, CounterResetHint::UnknownCounterReset),
            ],
            vec![
                CounterResetHint::UnknownCounterReset,
                CounterResetHint::CounterReset,
            ],
        ),
        (
            "detect real counter reset after stale NaN",
            vec![
                generate_test_histogram(2, CounterResetHint::UnknownCounterReset),
                stale_histogram(),
                generate_test_histogram(1, CounterResetHint::UnknownCounterReset),
            ],
            vec![
                CounterResetHint::UnknownCounterReset,
                CounterResetHint::UnknownCounterReset,
                CounterResetHint::CounterReset,
            ],
        ),
    ];

    for (name, histograms, expected_hints) in cases {
        // Check that we get the expected results with a fresh iterator.
        let mut stats_iterator =
            HistogramStatsIterator::new(Box::new(HistogramIterator::new(histograms.clone())));
        check(&mut stats_iterator, &histograms, &expected_hints);

        // Check that we get the same results if we reset and reuse that
        // iterator.
        stats_iterator.reset(Box::new(HistogramIterator::new(histograms.clone())));
        check(&mut stats_iterator, &histograms, &expected_hints);
        let _ = name;
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/histogram_stats_iterator_test.go::TestHistogramStatsMixedUse
fn test_histogram_stats_mixed_use() {
    let histograms = vec![
        generate_test_histogram(2, CounterResetHint::UnknownCounterReset),
        generate_test_histogram(4, CounterResetHint::UnknownCounterReset),
        generate_test_histogram(0, CounterResetHint::UnknownCounterReset),
    ];
    let stats_iterator = HistogramStatsIterator::new(Box::new(HistogramIterator::new(histograms)));

    let expected_hints = [
        CounterResetHint::UnknownCounterReset,
        CounterResetHint::NotCounterReset,
        CounterResetHint::CounterReset,
    ];
    // Note that statsIterator always returns float histograms.
    let mut actual_hints = Vec::new();
    assert_eq!(SampleValueKind::FloatHistogram, stats_iterator.next());
    let (_, h) = stats_iterator.at_float_histogram();
    actual_hints.push(h.counter_reset_hint);
    assert_eq!(SampleValueKind::FloatHistogram, stats_iterator.next());
    let (_, h) = stats_iterator.at_float_histogram();
    // We call AtFloatHistogram here again "randomly" to check idempotency.
    let (_, h2) = stats_iterator.at_float_histogram();
    assert!(h.prom_equals(&h2));
    actual_hints.push(h.counter_reset_hint);
    assert_eq!(SampleValueKind::FloatHistogram, stats_iterator.next());
    let (_, fh) = stats_iterator.at_float_histogram();
    actual_hints.push(fh.counter_reset_hint);

    assert_eq!(SampleValueKind::None, stats_iterator.next());
    assert_eq!(expected_hints, actual_hints.as_slice());
}
