//! Regression for the CI divergence `sum by () (sort_by_label(e{...}, "inst", "job"))`.
//!
//! Go assembles the matrix of a range function call from a map, so the order in which `sum`
//! accumulates the series (and therefore the result for values like 1e308, 1e308, -1e308) is
//! random between runs. Rust must stay deterministic: series are summed in first-appearance
//! order, never in hash-map order.

use std::sync::Arc;

use mimir_promql::engine::{
    Engine, EngineOpts, StaticSeries, StorageSample, StorageSeries, StorageSeriesTrait, Value,
};
use mimir_promql::labels::Labels;

fn series(inst: &str, job: &str, values: &[f64]) -> Box<dyn StorageSeriesTrait> {
    let samples = values
        .iter()
        .enumerate()
        .map(|(i, &f)| StorageSample {
            t: i as i64 * 15_000,
            f,
            ..Default::default()
        })
        .collect();
    Box::new(StorageSeries::new(
        Labels::from_pairs([("__name__", "e"), ("inst", inst), ("job", job)]),
        samples,
    ))
}

fn run(query: &str) -> Vec<(i64, u64)> {
    let engine = Engine::new(EngineOpts {
        enable_experimental_functions: true,
        ..Default::default()
    });
    let data = StaticSeries::new(vec![
        series("0", "a", &[1.0, 2.0, 3.0, 1e308]),
        series("1", "a", &[1.0, 2.0, 3.0, -1e308]),
        series("2", "b", &[1.0, 2.0, 3.0, 1e308]),
    ]);
    let query = engine
        .new_range_query(Arc::new(data), None, query, 0, 45_000, 15_000)
        .unwrap();
    let result = query.exec();
    query.close();
    assert!(result.error.is_none(), "{:?}", result.error);
    let Some(Value::Matrix(matrix)) = result.value else {
        panic!("expected a matrix")
    };
    assert_eq!(1, matrix.len());
    matrix[0]
        .floats
        .iter()
        .map(|p| (p.t, p.f.to_bits()))
        .collect()
}

#[test]
fn sum_over_sort_by_label_in_a_range_query_is_deterministic() {
    let query = r#"sum by () (sort_by_label(e{job=~"a|b"}, "inst", "job"))"#;
    let first = run(query);
    assert_eq!(4, first.len());
    for _ in 0..200 {
        assert_eq!(
            first,
            run(query),
            "the sum must not depend on map iteration order"
        );
    }
    // Series are accumulated in the order they first appear: 1e308 + -1e308 cancels before the
    // third series is added, so the last step does not overflow.
    assert_eq!(1e308f64.to_bits(), first[3].1);
}
