#![allow(clippy::unwrap_used)]
//! Ported from github.com/prometheus/prometheus/promql/matrix_budget_test.go

use std::panic::{catch_unwind, AssertUnwindSafe};

use mimir_promql::engine::matrix_budget::{Evaluator, QueryBudget, QuerySamples};
use mimir_promql::engine::storage::SampleValueKind;
use mimir_promql::engine::storage::VecSampleIterator;
use mimir_promql::engine::EngineError;

#[test]
// Upstream: github.com/prometheus/prometheus/promql/matrix_budget_test.go::TestMatrixIterator_checkContext_CancellationAccounting
fn test_matrix_iterator_check_context_cancellation_accounting() {
    for quota in [0i64, 30] {
        for billed in [0usize, 7, 20] {
            for step in [0i64, -1] {
                let ev = Evaluator::new(
                    QueryBudget {
                        enabled: true,
                        max_samples_read: quota,
                        ..Default::default()
                    },
                    QuerySamples::new(true),
                );
                ev.samples_stats_mut().init_step_tracking(0, 0, 1);
                ev.consume_matrix_samples(10, 0);
                let mut it = ev.new_matrix_iterator(30);
                let samples: Vec<_> = (0..21)
                    .map(|i| mimir_promql::engine::StorageSample {
                        t: i,
                        st: 0,
                        f: i as f64,
                        h: None,
                        fh: None,
                    })
                    .collect();
                it.reset(Box::new(VecSampleIterator::new(samples)));
                it.begin_frame(step);
                assert_eq!(SampleValueKind::Float, it.seek(-1, -1, 20));
                let mut buf = it.buffer();
                for _ in 0..billed {
                    assert_eq!(SampleValueKind::Float, buf.next());
                    let _ = buf.at();
                    ev.consume_matrix_samples(1, step);
                }
                ev.cancel();
                let err = catch_unwind(AssertUnwindSafe(|| it.check_context()));
                let payload = err.err().unwrap_or_else(|| panic!("expected cancellation"));
                assert_eq!(
                    Some(&EngineError::QueryCanceled),
                    payload.downcast_ref::<EngineError>()
                );
                let want = if step < 0 { 10 } else { 30 };
                assert_eq!(
                    want,
                    ev.budget().samples_read,
                    "quota={quota} billed={billed} step={step}"
                );
                assert_eq!(
                    want,
                    ev.samples_stats().samples_read,
                    "quota={quota} billed={billed} step={step}"
                );
                assert_eq!(
                    Some(vec![want]),
                    ev.samples_stats().samples_read_per_step.clone(),
                    "quota={quota} billed={billed} step={step}"
                );
            }
        }
    }
}
