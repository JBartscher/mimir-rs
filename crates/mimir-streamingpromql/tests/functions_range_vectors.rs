#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/functions/range_vectors_test.go::Test_runDoubleExponentialSmoothing
// Upstream: pkg/streamingpromql/operators/functions/range_vectors_test.go::Test_pickAnchorStartIndices

use std::sync::Arc;

use mimir_streamingpromql::operators::functions::range_vectors::{
    calculate_double_exponential_smoothing, pick_anchor_start_indices,
};
use mimir_streamingpromql::types::FPoint;
use mimir_tsdb::chunkenc::FloatHistogram;

#[test]
fn test_run_double_exponential_smoothing() {
    let cases = [
        (Vec::new(), Vec::new(), false),
        (vec![1.0; 6], Vec::new(), true),
        (vec![1.0; 3], vec![1.0; 3], true),
        (vec![1.0; 4], vec![1.0; 2], true),
        (vec![1.0; 2], vec![1.0; 4], true),
        (vec![1.0], vec![1.0; 5], true),
    ];
    for (head, tail, has) in cases {
        let head: Vec<FPoint> = head.into_iter().map(|f| FPoint::new(0, f)).collect();
        let tail: Vec<FPoint> = tail.into_iter().map(|f| FPoint::new(0, f)).collect();
        let result = calculate_double_exponential_smoothing(&head, &tail, 0.1, 0.1).unwrap();
        assert_eq!(result.has_float, has);
        if has {
            assert!((result.f - 1.0).abs() < 1e-12);
        }
    }
}

#[test]
fn test_pick_anchor_start_indices() {
    struct Case {
        name: &'static str,
        floats: Vec<i64>,
        hists: Vec<i64>,
        range_start: i64,
        want: (usize, usize, bool),
    }
    let cases = [
        Case {
            name: "empty window",
            floats: vec![0, 60, 120],
            hists: vec![0, 60],
            range_start: 120,
            want: (0, 0, false),
        },
        Case {
            name: "no anchor",
            floats: vec![60, 120],
            hists: vec![90],
            range_start: 0,
            want: (0, 0, true),
        },
        Case {
            name: "float-only anchor",
            floats: vec![60, 120, 180],
            hists: vec![],
            range_start: 120,
            want: (1, 0, true),
        },
        Case {
            name: "histogram-only anchor",
            floats: vec![],
            hists: vec![60, 120, 180],
            range_start: 120,
            want: (0, 1, true),
        },
        Case {
            name: "mixed float later",
            floats: vec![120, 180, 240],
            hists: vec![0, 60],
            range_start: 120,
            want: (0, 2, true),
        },
        Case {
            name: "mixed hist later",
            floats: vec![60],
            hists: vec![120, 180],
            range_start: 120,
            want: (1, 0, true),
        },
        Case {
            name: "tie float wins",
            floats: vec![120, 180],
            hists: vec![120, 180],
            range_start: 120,
            want: (0, 1, true),
        },
    ];
    for case in cases {
        let floats = case.floats.clone();
        let hists = case.hists.clone();
        let (f, h, has) = pick_anchor_start_indices(
            move |i| {
                floats
                    .get(i)
                    .map(|t| (0.0, *t, true, i + 1))
                    .unwrap_or((0.0, 0, false, i))
            },
            move |i| {
                hists
                    .get(i)
                    .map(|t| (None::<Arc<FloatHistogram>>, *t, true, i + 1))
                    .unwrap_or((None, 0, false, i))
            },
            case.floats.len(),
            case.hists.len(),
            case.range_start,
        );
        assert_eq!((f, h, has), case.want, "{}", case.name);
    }
}
