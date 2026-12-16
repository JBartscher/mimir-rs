#![allow(clippy::unwrap_used)]
//! Ported from pkg/frontend/querymiddleware/split_and_cache_test.go.
use mimir_frontend::querymiddleware::{
    roundtrip::{new_empty_prometheus_response, Config, Context, MetricsQueryRequest},
    tripperware::TripperwareBuilder,
    Codec, MockLimits,
};
use parking_lot::{Condvar, Mutex};
use std::{sync::Arc, time::Duration};

#[test]
fn cache_misses_dispatch_concurrently_under_the_tenant_limit() {
    #[derive(Default)]
    struct Observed {
        in_flight: usize,
        peak: usize,
        ids: Vec<i64>,
    }
    let stats = Arc::new((Mutex::new(Observed::default()), Condvar::new()));
    let config = Config {
        use_mqe_for_splitting_and_caching_results: false,
        enable_remote_execution: true,
        split_queries_by_interval: Duration::from_secs(3600),
        max_retries: 0,
        ..Config::with_defaults()
    };
    let limits = MockLimits {
        max_query_parallelism: 2,
        ..Default::default()
    };
    let observed = stats.clone();
    let transport = TripperwareBuilder::new(config, Arc::new(limits), Codec::default())
        .with_engine_handler(Arc::new(move |_: &Context, req: &MetricsQueryRequest| {
            let (lock, cv) = observed.as_ref();
            let mut stats = lock.lock();
            stats.ids.push(req.get_id());
            stats.in_flight += 1;
            stats.peak = stats.peak.max(stats.in_flight);
            cv.notify_all();
            // Serial dispatch must fail the assertion, not hang the test.
            cv.wait_while_for(&mut stats, |s| s.ids.len() == 1, Duration::from_secs(2));
            stats.in_flight -= 1;
            Ok(new_empty_prometheus_response())
        }))
        .build()(Arc::new(|_: &http::Request<Vec<u8>>| {
        unreachable!("HTTP terminal")
    }));
    let req = http::Request::builder()
        .uri("/api/v1/query_range?query=up&start=0&end=14400&step=60")
        .header("X-Scope-OrgID", "test")
        .body(vec![])
        .unwrap();
    transport.round_trip(&req).unwrap();
    let mut observed = stats.0.lock();
    observed.ids.sort_unstable();
    assert_eq!(observed.ids, [1, 2, 3, 4]);
    assert_eq!(observed.peak, 2);
}
